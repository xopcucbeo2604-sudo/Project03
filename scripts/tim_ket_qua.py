#!/usr/bin/env python3
"""
Tìm kết quả cho các phiên đã qua ngày (dùng Gemini)  /  Find results for past auctions (Gemini)

Chạy trong workflow "Tìm kết quả, bỏ cọc…" (.github/workflows/tim-ket-qua.yml):
    python scripts/tim_ket_qua.py

0. CHUẨN HÓA TRẠNG THÁI (ghi thẳng data.csv, không cần duyệt) – quy ước:
   - "Đã đấu giá"  = có GIÁ TRÚNG CAO NHẤT (bán được một phần vẫn là Đã đấu giá; bỏ cọc một phần / nộp đủ tiền
                     ghi ở cột Sau đấu giá). Đã có tin sau phiên nhưng thiếu giá trúng → giữ nguyên, không tự đổi.
   - "Chờ kết quả" = đã qua ngày đấu giá nhưng CHƯA có giá trúng cao nhất
   - "Sắp đấu giá" = ngày đấu giá chưa tới (hôm nay hoặc sau)
   - "Đấu giá lại" (phiên CŨ ế toàn bộ, đã/được đem đấu lại) nhưng lại có giá trúng → chuyển "Đã đấu giá".
   ("Hủy/bỏ cọc" giữ nguyên. Không còn trạng thái "Đã nộp tiền" – dòng cũ chuyển "Đã đấu giá" + Sau đấu giá "Đã nộp đủ tiền".)
   Phiên "Chờ kết quả" quá 60 ngày kể từ ngày đấu giá → XÓA khỏi data.csv, chuyển sang data/phien-da-xoa.csv.
   Phiên "Đấu giá lại" quá 60 ngày mà vẫn TRỐNG cột Phiên sau → cũng chuyển sang data/phien-da-xoa.csv.
   (lưu trữ, khôi phục được bằng cách chép dòng về data.csv; nút "🔁 Tự phân loại phiên" trong admin tự đưa phiên cũ
   trở lại khi có phiên đấu lại khớp.)
1. TÌM KẾT QUẢ – phiên "Chờ kết quả" (≤ 60 ngày, phiên lâu chưa tìm nhất làm trước):
   a. Google News theo tên xã mới/cũ (+ tên khu), chỉ nhận bài ĐĂNG từ ngày phiên đến 120 ngày sau.
   b. Gemini xem các tiêu đề cùng thông tin phiên → chọn tối đa 3 bài có khả năng nêu kết quả CHÍNH phiên này.
   c. Gemini đọc toàn văn từng bài, được cho biết NGÀY ĐĂNG BÀI và thông tin phiên (xã, khu, ngày, số thửa,
      giá khởi điểm) → trả "khop" + số liệu kết quả + ngày phiên ghi trong bài.
   d. Chỉ nhận khi: Gemini xác nhận đúng phiên, có giá trúng cao nhất hoặc số thửa trúng, và ngày phiên trong bài
      (nếu bài ghi) lệch ≤ 3 ngày so với ngày phiên trong dữ liệu.
   → thêm vào cho-duyet.csv một dòng "cập nhật kết quả" (_cap_nhat_id = mã phiên); Duyệt trong admin sẽ ghi vào phiên cũ.
   e. Bài chỉ nêu số thửa trúng / tổng tiền mà chưa có giá trúng cao nhất → vẫn tạo dòng cập nhật "kết quả một phần"
      (phiên vẫn được tìm tiếp cho tới khi có giá trúng cao nhất).
1b. QUÉT BÀI TỔNG HỢP (chạy trước bước 1) – không tìm theo từng phiên mà gom mọi bài kết quả đấu giá đất gần đây, Gemini đọc
   mỗi bài MỘT lần, liệt kê tất cả phiên trong bài, rồi ghép với các phiên "Chờ kết quả" theo tỉnh + xã (mới/cũ) + ngày + khu.
   Một bài có thể cập nhật nhiều phiên. Không phân biệt được phiên nào → bỏ qua, không đoán.
2. TIN SAU ĐẤU GIÁ – phiên "Đã đấu giá" trong 180 ngày: tìm tin bỏ cọc / hủy kết quả / nộp đủ tiền, Gemini đọc và
   xác nhận đúng phiên → dòng cập nhật "Sau đấu giá".
Bài đã xem lưu ở data/ket-qua-da-xem.json (theo từng phiên) để không đọc lại.
Lần chạy đầu: xóa các dòng cập nhật do bản cũ tạo (cách lấy "tìm kết quả (…, điểm…)" / "tin sau đấu giá (…, điểm…)"), chưa duyệt.
Không có GEMINI_API_KEY → chỉ làm bước 0. Hết hạn mức Gemini → dừng, lần sau làm tiếp (không đoán bằng quy tắc).
Dùng chung hàm Gemini của scripts/quet_lich_su.py và hàm tải bài của scripts/dien_tin_cho_duyet.py. Chỉ thư viện chuẩn.
"""
import csv, html, io, json, os, re, sys, time, urllib.parse
from datetime import date, datetime, timedelta, timezone
from xml.etree import ElementTree as ET

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dien_tin_cho_duyet as D
import quet_lich_su as Q             # gemini_json, num, fmt, iso

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data.csv")
PEND = os.path.join(ROOT, "cho-duyet.csv")
SEEN = os.path.join(ROOT, "data", "ket-qua-da-xem.json")
ARCHIVE = os.path.join(ROOT, "data", "phien-da-xoa.csv")
CHO_KQ_MAX_DAYS = int(os.environ.get("CHO_KQ_MAX_DAYS", "60"))     # "Chờ kết quả" quá số ngày này → xóa khỏi data.csv
DAU_LAI_MAX_DAYS = int(os.environ.get("DAU_LAI_MAX_DAYS", "60"))   # "Đấu giá lại" chưa có Phiên sau quá số ngày này → xóa
TODAY = datetime.now(timezone(timedelta(hours=7))).date()
MAX_SESSIONS = int(os.environ.get("MAX_SESSIONS", "25"))
MAX_AFTER = int(os.environ.get("MAX_AFTER", "20"))
BUDGET_MIN = float(os.environ.get("TIME_BUDGET_MIN", "15"))
MAX_DAYS = CHO_KQ_MAX_DAYS
AFTER_DAYS = 180
PUB_WINDOW = 120                      # bài kết quả phải đăng trong 120 ngày sau phiên
READ_PER_SESSION = 3
MAX_SWEEP = int(os.environ.get("MAX_SWEEP", "25"))     # số bài tổng hợp đọc tối đa mỗi lượt
SWEEP_DAYS = 14                       # ngày thường chỉ quét bài đăng 14 ngày gần nhất; 7 ngày một lần quét lại cả khoảng chờ
FINAL_AFTER = {"Bỏ cọc", "Đã hủy kết quả", "Đã nộp đủ tiền"}
RESULT_KEYS = ["so_thua_trung", "gia_trung_min", "gia_trung_max", "tong_tien_ty", "nguoi_tham_gia"]
GN = "https://news.google.com/rss/search?hl=vi&gl=VN&ceid=VN:vi&q="
# báo hay đăng kết quả phiên cấp xã ở Hà Nội (thêm báo khác tại đây)
REPORT_SITES = "site:hanoimoi.vn OR site:hanoionline.vn OR site:kinhtedothi.vn OR site:laodong.vn OR site:cafef.vn"
STOP = set("khu diem o lo dat thua thon xom to dan pho lang xa phuong huyen quan thi tran va cac tai dau gia quyen su dung con lai khac moi cu so nhung cum ho tro dinh cu xen ket hoi truong ubnd phuc vu san xuat nong nghiep truc tuyen".split())
T0 = time.monotonic()


def log(*a): print(*a, flush=True)


def fold(s):
    import unicodedata
    s = unicodedata.normalize("NFD", str(s or "")).replace("đ", "d").replace("Đ", "D")
    return re.sub(r"\s+", " ", "".join(c for c in s if unicodedata.category(c) != "Mn").lower()).strip()


def toks(s, own=""):
    o = set(re.split(r"[^a-z0-9]+", fold(own)))
    return {w for w in re.split(r"[^a-z0-9]+", fold(s)) if len(w) > 1 and not w.isdigit() and w not in STOP and w not in o}


def tu_khu(s, own=""):
    """Từ riêng trong tên khu, GIỮ DẤU tiếng Việt (để tìm Google), theo thứ tự xuất hiện."""
    ok = toks(s, own)
    return list(dict.fromkeys(w for w in re.split(r"[^\w]+", s or "") if fold(w) in ok))


def than_bai(raw, title):
    """Như D.body nhưng giữ tới 14.000 ký tự và không cắt ở khối "Xem thêm / Tin liên quan" nằm giữa bài."""
    t = re.sub(r"!\[[^\]]*\]\([^)]*\)", " ", raw)
    t = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", t)
    t = re.sub(r"[*_#>`|]+", " ", t); t = re.sub(r"[ \t\u00a0]+", " ", t)
    i = t.find("Markdown Content:")
    if i >= 0: t = t[i + 17:]
    k = (title or "")[:40].strip()
    if len(k) > 15 and k in t: t = t[t.index(k):]
    return t[:14000]


def co(v): return str(v or "").strip().lower() in ("co", "có")


def read_csv(path):
    if not os.path.exists(path): return [], []
    with open(path, encoding="utf-8-sig", newline="") as fh:
        rd = csv.DictReader(fh); return list(rd.fieldnames or []), list(rd)


def write_csv(path, head, rows):
    buf = io.StringIO(); w = csv.DictWriter(buf, fieldnames=head, extrasaction="ignore", lineterminator="\n")
    w.writeheader(); [w.writerow({k: r.get(k, "") for k in head}) for r in rows]
    open(path, "w", encoding="utf-8", newline="").write(buf.getvalue())


def old_communes(r):
    """'xã Kim Nỗ, huyện Đông Anh; xã Kim Chung…' → ['Kim Nỗ', 'Kim Chung']"""
    return [m.group(2).strip() for m in re.finditer(r"(xã|phường|thị trấn)\s+([^,;()]+)", r.get("dia_danh_cu") or "")]


def ai_off(): return (not D.AI_KEY) or D._ai_state["off"]


def time_left(share=1.0): return time.monotonic() - T0 < BUDGET_MIN * 60 * share


def search(q):
    try:
        raw = D.get(GN + urllib.parse.quote(q), timeout=30)
        out = []
        for it in ET.fromstring(raw.encode("utf-8")).iter("item"):
            try: pd = datetime.strptime((it.findtext("pubDate") or "").strip(), "%a, %d %b %Y %H:%M:%S %Z").date()
            except Exception: pd = None
            src = it.find("source"); srcname = (src.text or "").strip() if src is not None else ""
            title = html.unescape(it.findtext("title") or "").strip()
            if srcname and title.endswith(" - " + srcname): title = title[: -len(srcname) - 3].strip()
            out.append({"title": title, "link": (it.findtext("link") or "").strip(), "pub": pd, "src": srcname})
        return out
    except Exception as ex:
        log(f"    tìm lỗi: {ex}"); return []


def mo_ta_phien(r):
    """Thông tin phiên để Gemini đối chiếu."""
    parts = [f"mã {r.get('id', '')}", f"ngày phiên {r.get('ngay', '')}", f"tỉnh {r.get('tinh', '')}", f"xã/phường (tên mới) {r.get('xa', '')}"]
    if r.get("dia_danh_cu"): parts.append(f"địa danh cũ {r['dia_danh_cu']}")
    if r.get("khu"): parts.append(f"khu {r['khu']}")
    if r.get("so_thua"): parts.append(f"{r['so_thua']} thửa")
    if r.get("gia_khoi_diem"): parts.append(f"giá khởi điểm {r['gia_khoi_diem']} tr/m²")
    if r.get("gia_trung_max"): parts.append(f"giá trúng cao nhất {r['gia_trung_max']} tr/m²")
    if r.get("loai_dat"): parts.append(r["loai_dat"])
    return "; ".join(parts)


# ---------------------------------------------------------------- Gemini: chọn tiêu đề
PICK = """Phiên đấu giá quyền sử dụng đất cần tìm tin: {phien}.
Mục tiêu: tìm bài báo nêu {muc_tieu} của CHÍNH phiên này.
Dưới đây là các tiêu đề tin (đánh số). Chọn TỐI ĐA 3 tiêu đề có khả năng cao nói về đúng phiên này (đúng xã/khu, đúng đợt),
xếp theo khả năng giảm dần. Được chọn cả bài TỔNG HỢP nhiều phiên đấu giá đất của tỉnh/thành này đăng sau ngày phiên, dù tiêu đề
không nhắc tên xã (VD "Đấu giá đất ven Hà Nội hạ nhiệt"), xếp sau các bài nêu đúng xã. Bỏ tiêu đề về xã/tỉnh khác, phiên khác, thông báo trước phiên, chính sách chung.
Trả về DUY NHẤT JSON {{"chon":[số…]}} (không có thì {{"chon":[]}}).

{ds}"""


def pick_titles(r, cands, muc_tieu):
    if not cands: return []
    ds = "\n".join(f"{i + 1}. {c['title']} ({c['src']}, đăng {c['pub'] or '?'})" for i, c in enumerate(cands))
    j = Q.gemini_json(PICK.format(phien=mo_ta_phien(r), muc_tieu=muc_tieu, ds=ds))
    if not j: return None
    out = []
    for x in j.get("chon", []):
        try:
            i = int(x) - 1
            if 0 <= i < len(cands) and cands[i] not in out: out.append(cands[i])
        except Exception: pass
    return out[:READ_PER_SESSION]


# ---------------------------------------------------------------- Gemini: đọc bài
READ_RESULT = """Bạn kiểm tra một bài báo có nêu KẾT QUẢ của đúng phiên đấu giá quyền sử dụng đất sau không.
PHIÊN CẦN TÌM: {phien}.
BÀI ĐĂNG NGÀY: {pub} (dd/mm/yyyy). TIÊU ĐỀ: {title}

Trả về DUY NHẤT JSON với các khóa (không biết thì ""):
- khop: "co" nếu bài nêu kết quả của CHÍNH phiên này (đúng xã – tên mới hoặc cũ, đúng khu/đợt), "khong" nếu nói phiên/khu/xã/đợt khác
  hoặc chỉ là thông báo trước phiên.
- ly_do: tối đa 15 chữ, vì sao khớp / không khớp.
- ngay_phien: ngày tổ chức phiên ghi trong bài, YYYY-MM-DD (suy ra năm sao cho không sau ngày đăng bài); bài không ghi → "".
  KHÔNG dùng ngày đăng bài hay ngày phê duyệt kết quả.
- so_thua_trung, nguoi_tham_gia: số nguyên.  gia_trung_min, gia_trung_max: TRIỆU đồng/m² (VD 125.2; "1,5 tỷ đồng/m²" → 1500).
- tong_tien_ty: tổng tiền trúng, tỷ đồng.
- dau_gia_lai: "co" nếu phiên ế TOÀN BỘ / không thành (không thửa nào có giá trúng) phải đấu lại, không thì "". Bán được một phần thì để "".
- bo_coc: "co" nếu bài nói có người trúng phiên này bỏ cọc / không nộp tiền.
- ghi_chu: tối đa 3 ý rất ngắn, cách nhau "; " (VD số thửa ế, chênh bao nhiêu lần giá khởi điểm). Tự viết lại, không chép.
Chỉ ghi số liệu của CHÍNH phiên này, không lấy số liệu phiên khác hay năm trước để so sánh. Không suy đoán.

NỘI DUNG:
{text}"""

READ_AFTER = """Bạn kiểm tra một bài báo có nêu tình hình SAU PHIÊN của đúng phiên đấu giá quyền sử dụng đất sau không.
PHIÊN: {phien}.
BÀI ĐĂNG NGÀY: {pub} (dd/mm/yyyy). TIÊU ĐỀ: {title}

Trả về DUY NHẤT JSON (không biết thì ""):
- khop: "co" nếu bài nói về CHÍNH phiên này (đúng xã – tên mới hoặc cũ, đúng khu/đợt, đúng thời điểm), "khong" nếu khác.
- ly_do: tối đa 15 chữ.
- sau_dau_gia: "Bỏ cọc" (có người trúng bỏ cọc / không nộp tiền) | "Đã hủy kết quả" | "Đã nộp đủ tiền" | "Đã nộp một phần" | "".
- huy_ca_phien: "co" nếu toàn bộ phiên bị hủy hoặc mọi thửa trúng đều bị bỏ cọc, không thì "".
- ghi_chu: tối đa 2 ý rất ngắn (VD "Bỏ cọc 12/40 thửa"). Tự viết lại, không chép.
Không suy đoán.

NỘI DUNG:
{text}"""


def read_article(prompt_tpl, r, c, link, texts):
    """Tải bài + hỏi Gemini. Trả dict / None (lỗi, để lần sau) / {} (không đọc được bài)."""
    try: raw = texts.get(link) or D.fetch_text(link); texts[link] = raw
    except Exception as ex: log(f"    không đọc được {link}: {ex}"); return {}
    text = than_bai(raw, c["title"])
    if len(text) < 200: return {}
    pub = c["pub"].strftime("%d/%m/%Y") if c["pub"] else "không rõ"
    return Q.gemini_json(prompt_tpl.format(phien=mo_ta_phien(r), pub=pub, title=c["title"], text=text[:14000]))


def candidates(r, d, qs, sk, seen, pub_to):
    cands = []
    for q in qs:
        n = 0
        for it in search(q):
            if not it["pub"] or it["pub"] < d or it["pub"] > pub_to: continue        # bài phải đăng sau phiên, trong khoảng cho phép
            if sk(it["link"]) in seen or any(x["link"] == it["link"] for x in cands): continue
            cands.append(it); n += 1                                                 # lọc xong mới đếm: Google hay trả bài ngoài khoảng ngày
            if n >= 8: break
        time.sleep(1.2)
    return cands[:30]


def resolve(c, links):
    link = links.get(c["link"]) or (D.decode_google(c["link"]) if "news.google." in c["link"] else c["link"])
    links[c["link"]] = link
    return link if link and "news.google." not in link else None


# ---------------------------------------------------------------- 0. chuẩn hóa trạng thái + xóa phiên chờ quá lâu
AUTO_ST = ("Sắp đấu giá", "Chờ kết quả", "Đã đấu giá")


def trang_thai_dung(r):
    """Trạng thái đúng theo quy ước; None = không tự đổi (Hủy/bỏ cọc, chưa có ngày, có tin sau phiên nhưng thiếu giá…)."""
    st = r.get("trang_thai", "")
    if st == "Đã nộp tiền":                                   # trạng thái cũ đã bỏ → Đã đấu giá + Sau đấu giá
        if not r.get("sau_dau_gia"): r["sau_dau_gia"] = "Đã nộp đủ tiền"
        return "Đã đấu giá"
    if st == "Đấu giá lại": return "Đã đấu giá" if Q.num(r.get("gia_trung_max")) else None   # bán được một phần → Đã đấu giá
    if st not in AUTO_ST: return None
    if Q.num(r.get("gia_trung_max")): return "Đã đấu giá"
    if r.get("sau_dau_gia") in FINAL_AFTER: return None        # có tin sau phiên nhưng chưa có giá trúng → để nguyên, cần bổ sung giá
    d = Q.iso(r.get("ngay"))
    if not d: return None
    return "Sắp đấu giá" if d >= TODAY else "Chờ kết quả"


def chuan_hoa(drows):
    """Đổi trạng thái theo quy ước; trả (danh sách thay đổi, dòng giữ lại, dòng bị xóa)."""
    doi, giu, xoa = [], [], []
    for r in drows:
        st = trang_thai_dung(r)
        if st and st != r.get("trang_thai"):
            doi.append(f"{r.get('id')}: {r.get('trang_thai')} → {st}"); r["trang_thai"] = st
        d = Q.iso(r.get("ngay")); st = r.get("trang_thai")
        if st == "Chờ kết quả" and d and (TODAY - d).days > CHO_KQ_MAX_DAYS:
            r["_ly_do_xoa"] = f"Chờ kết quả quá {CHO_KQ_MAX_DAYS} ngày"; xoa.append(r)
        elif st == "Đấu giá lại" and not (r.get("phien_sau") or "").strip() and d and (TODAY - d).days > DAU_LAI_MAX_DAYS:
            r["_ly_do_xoa"] = f"Đấu giá lại quá {DAU_LAI_MAX_DAYS} ngày chưa có Phiên sau"; xoa.append(r)
        else: giu.append(r)
    return doi, giu, xoa


def luu_tru(head, rows):
    """Ghi thêm các phiên bị xóa vào data/phien-da-xoa.csv (kèm ngày xóa, lý do)."""
    ah, arows = read_csv(ARCHIVE)
    h = ah or (head + ["_ngay_xoa", "_ly_do_xoa"])
    for x in head + ["_ngay_xoa", "_ly_do_xoa"]:
        if x not in h: h.append(x)
    for r in rows:
        arows.append({**r, "_ngay_xoa": TODAY.isoformat(), "_ly_do_xoa": r.get("_ly_do_xoa") or f"Chờ kết quả quá {CHO_KQ_MAX_DAYS} ngày"})
    os.makedirs(os.path.dirname(ARCHIVE), exist_ok=True)
    write_csv(ARCHIVE, h, arows)


# ---------------------------------------------------------------- dòng cập nhật kết quả
def them_cap_nhat(r, dhead, prows, waiting, j, c, link, cach):
    """Thêm dòng cập nhật kết quả cho phiên r vào cho-duyet.csv. Trả True nếu có thêm."""
    p, moi = {k: r.get(k, "") for k in dhead}, []
    for k in RESULT_KEYS:
        v = Q.num(j.get(k))
        if not v or v <= 0: continue
        v = str(int(v)) if k in ("so_thua_trung", "nguoi_tham_gia") else Q.fmt(v)
        if v != p.get(k): moi.append(k)
        p[k] = v
    gmax, gmin, tong, trung = (Q.num(p.get(k)) for k in ("gia_trung_max", "gia_trung_min", "so_thua", "so_thua_trung"))
    if gmax and gmin and gmin > gmax: p["gia_trung_min"] = r.get("gia_trung_min", "")
    lai = co(j.get("dau_gia_lai")) and not gmax and not trung
    if not lai and not ({"gia_trung_max", "so_thua_trung", "tong_tien_ty"} & set(moi)): return False      # không có gì mới
    p["trang_thai"] = "Đấu giá lại" if lai else "Đã đấu giá"
    if co(j.get("bo_coc")): p["sau_dau_gia"] = "Bỏ cọc"
    add = [x.strip() for x in str(j.get("ghi_chu") or "").split(";") if x.strip() and x.strip() not in (p.get("ghi_chu") or "")]
    if tong and trung and trung > tong: add.append(f"⚠ Bài ghi {int(trung)} thửa trúng, nhiều hơn {int(tong)} thửa của phiên – kiểm tra có đúng phiên không")
    if not lai and not gmax: add.append("Kết quả một phần, chưa có giá trúng cao nhất")
    if add: p["ghi_chu"] = "; ".join(filter(None, [p.get("ghi_chu"), *add]))
    p["link_thong_bao"] = r.get("link_thong_bao") or r.get("link", "")
    p["link"], p["nguon"] = link, D.src_name(link, c.get("src") or p.get("nguon"))
    p["link_ket_qua"], p["nguon_ket_qua"] = link, p["nguon"]
    p.update({"_cap_nhat_id": r.get("id", ""), "_tieu_de": c["title"], "_ngay_dang": c["pub"].isoformat() if c["pub"] else "",
              "_ngay_lay": TODAY.isoformat(), "_cach_lay": cach, "_da_doc": TODAY.isoformat(),
              "_tu_dien": ",".join(moi + ["trang_thai"] + (["sau_dau_gia"] if co(j.get("bo_coc")) else []))})
    prows.append(p); waiting.add(r.get("id"))
    log(f"    → dòng cập nhật kết quả cho {r.get('id')}: " + ", ".join(f"{k}={p[k]}" for k in RESULT_KEYS if p.get(k)))
    return True


# ---------------------------------------------------------------- 1b. quét bài tổng hợp
OR = Q.OR
SWEEP_Q = [
    '"trúng đấu giá" đất "Hà Nội"',
    '"đấu giá" đất "Hà Nội" ("giá trúng" OR "trúng cao nhất" OR "thửa đất" "thành công" OR "thu về")',
    '"đấu giá" đất xã ("trúng" OR "thành công" OR "kết quả") (' + REPORT_SITES + ')',
    '"trúng đấu giá" đất ' + OR(["Bắc Ninh", "Bắc Giang", "Hưng Yên", "Thái Bình", "Phú Thọ", "Vĩnh Phúc"]),
    '"trúng đấu giá" đất ' + OR(["Hòa Bình", "Thái Nguyên", "Bắc Kạn", "Ninh Bình", "Hà Nam", "Nam Định"]),
]
SWEEP_PICK = """Bạn lọc tiêu đề báo để tìm bài có thể nêu KẾT QUẢ phiên đấu giá quyền sử dụng đất đã diễn ra tại: {tinh}.
Chọn: bài nêu kết quả một phiên (giá trúng, số thửa trúng, thu về bao nhiêu tỷ, ế, không có người tham gia…) VÀ bài tổng hợp / nhận định
thị trường đấu giá đất địa phương có khả năng nhắc số liệu các phiên gần đây.
Bỏ: thông báo sắp đấu giá, văn bản luật, tỉnh khác, đấu giá không phải đất (biển số, xe, mỏ, tài sản thi hành án).
Trả về DUY NHẤT JSON {{"chon":[số…]}}, bài nêu kết quả cụ thể xếp trước (không có thì {{"chon":[]}}).

{ds}"""
SWEEP_READ = """Bạn trích xuất KẾT QUẢ các phiên đấu giá quyền sử dụng đất từ một bài báo tiếng Việt.
BÀI ĐĂNG NGÀY: {pub} (dd/mm/yyyy). TIÊU ĐỀ: {title}

Liệt kê MỌI phiên đấu giá đất ĐÃ DIỄN RA mà bài có số liệu kết quả (giá trúng, số thửa trúng hoặc tổng tiền trúng), kể cả phiên chỉ được
nhắc lại; và phiên không thành (không thửa nào có người trúng). Mỗi khu/đợt là một mục riêng; KHÔNG gộp số liệu nhiều phiên.
Mỗi mục có các khóa (bài không nêu thì ""):
- ngay: ngày TỔ CHỨC PHIÊN, YYYY-MM-DD (suy ra năm sao cho không sau ngày đăng bài). KHÔNG dùng ngày đăng bài, ngày phê duyệt kết quả.
- tinh, xa (không kèm chữ "xã"/"phường"), xa_cu (tên xã cũ nếu bài nêu), khu (tên khu/điểm/thôn).
- so_thua (số thửa đưa ra), so_thua_trung, nguoi_tham_gia: số nguyên.
- gia_trung_min, gia_trung_max: TRIỆU đồng/m² (VD 125.2; "1,5 tỷ đồng/m²" → 1500). Không lấy tổng giá một lô, không lấy giá khởi điểm.
- tong_tien_ty: tổng tiền trúng của riêng phiên này, tỷ đồng.
- dau_gia_lai: "co" nếu không thửa nào có người trúng.  bo_coc: "co" nếu người trúng phiên này bỏ cọc.
- ghi_chu: tối đa 2 ý rất ngắn, tự viết lại.
Chỉ ghi điều bài nêu rõ, không suy đoán. Trả về DUY NHẤT JSON {{"phien":[{{…}}]}} (không có → {{"phien":[]}}).

NỘI DUNG:
{text}"""


def ghep_phien(s, pub, cho):
    """Phiên s (Gemini đọc từ bài đăng ngày pub) ứng với phiên nào trong danh sách chờ? → (dòng, lý do)."""
    tinh = re.sub(r"^(tỉnh|thành phố|TP\.?)\s+", "", str(s.get("tinh") or "").strip(), flags=re.I)
    tinh = Q.OLD_PROV.get(tinh, tinh)
    ten = {Q.fold(s.get(k)) for k in ("xa", "xa_cu")} - {""}
    if not ten: return None, "bài không nêu xã"
    ung = [r for r in cho if Q.names(r) & ten and (not tinh or Q.fold(r.get("tinh")) == Q.fold(tinh))]
    if not ung: return None, "không có phiên chờ ở xã này"
    ds, n = Q.iso(s.get("ngay")), Q.num(s.get("so_thua"))
    diem = []
    for r in ung:
        d = Q.iso(r.get("ngay"))
        if d > pub: continue                                       # phiên chưa diễn ra khi bài đăng
        tk, sk = toks(r.get("khu"), r.get("xa")), toks(s.get("khu"), r.get("xa"))
        khu = len(tk & sk) >= min(2, len(tk), len(sk)) if tk and sk else None
        thua = None if not n or not Q.num(r.get("so_thua")) else n == Q.num(r.get("so_thua"))
        if ds:
            lech = abs((ds - d).days)
            if lech > 3 or (lech > 1 and not khu and not thua): continue
        elif (pub - d).days > 14 or not (khu or thua): continue    # bài không ghi ngày → phải khớp khu hoặc số thửa
        else: lech = 2
        if khu is False and thua is False: continue                # khác cả khu lẫn số thửa → phiên khác cùng xã
        diem.append(((3 if khu else 0) + (2 if thua else 0) + (3 - lech), r, khu is False))
    if not diem: return None, "không khớp ngày / khu"
    diem.sort(key=lambda x: -x[0])
    if len(diem) > 1 and diem[0][0] == diem[1][0]: return None, "nhiều phiên cùng xã, không phân biệt được"
    if diem[0][2]: s["ghi_chu"] = "; ".join(filter(None, [str(s.get("ghi_chu") or ""), f"⚠ Bài ghi khu “{s.get('khu')}” – kiểm tra có đúng phiên không"]))
    return diem[0][1], ""


def sweep(drows, dhead, prows, seen, waiting):
    cho = [r for r in drows if r.get("trang_thai") == "Chờ kết quả" and Q.iso(r.get("ngay")) and not r.get("gia_trung_max")]
    if not cho: return 0
    full = seen.get("tong_hop|_quet_du", "") < (TODAY - timedelta(days=7)).isoformat()
    dau = min(Q.iso(r["ngay"]) for r in cho)
    if not full: dau = max(dau, TODAY - timedelta(days=SWEEP_DAYS))
    sk, cands, titles, ok_all = (lambda u: "tong_hop|" + u), [], set(), True
    a = dau
    while a <= TODAY:
        b = a + timedelta(days=10)
        for q in SWEEP_Q:
            if not time_left(0.25): ok_all = False; break
            for it in search(f"{q} after:{(a - timedelta(days=1)).isoformat()} before:{b.isoformat()}"):
                ft = fold(it["title"])
                if not it["pub"] or it["pub"] < dau or "dau gia" not in ft or re.search(Q.PRE_NO, ft): continue
                if sk(it["link"]) in seen or ft[:90] in titles: continue
                titles.add(ft[:90]); cands.append(it)
            time.sleep(1.2)
        a = b
    cands.sort(key=lambda x: x["pub"], reverse=True)
    log(f"Quét bài tổng hợp từ {dau}: {len(cands)} tiêu đề mới")
    chon, tinh = [], ", ".join(Q.PROVINCES)
    for i in range(0, len(cands), 40):
        if ai_off() or not time_left(0.35): ok_all = False; break
        lo = cands[i:i + 40]
        ds = "\n".join(f"{n + 1}. {c['title']} ({c['src']}, đăng {c['pub']})" for n, c in enumerate(lo))
        j = Q.gemini_json(SWEEP_PICK.format(tinh=tinh, ds=ds))
        if not j or not isinstance(j.get("chon"), list): ok_all = False; continue          # lỗi → lần sau xét lại
        ix = {int(x) - 1 for x in j["chon"] if str(x).strip().isdigit()}
        for n, c in enumerate(lo):
            if n in ix: chon.append(c)
            else: seen[sk(c["link"])] = TODAY.isoformat()
    if len(chon) > MAX_SWEEP: ok_all = False
    n_them, links, texts = 0, {}, {}
    for c in chon[:MAX_SWEEP]:
        if ai_off() or not time_left(0.5): ok_all = False; break
        link = resolve(c, links)
        if not link: ok_all = False; continue
        if sk(link) in seen: seen[sk(c["link"])] = TODAY.isoformat(); continue
        try: text = than_bai(D.fetch_text(link), c["title"])
        except Exception as ex:
            lan = f"tong_hop|_loi|{link}"
            log(f"    không đọc được {link}: {ex}")
            if lan in seen: seen[sk(c["link"])] = TODAY.isoformat()                          # lỗi lần thứ hai → thôi
            seen[lan] = TODAY.isoformat(); continue
        j = Q.gemini_json(SWEEP_READ.format(pub=c["pub"].strftime("%d/%m/%Y"), title=c["title"], text=text)) if len(text) >= 200 else {"phien": []}
        if not isinstance(j, dict): ok_all = False; continue
        seen[sk(c["link"])] = seen[sk(link)] = TODAY.isoformat()
        phien = [x for x in (j.get("phien") or []) if isinstance(x, dict)]
        log(f"  ▸ {c['title'][:80]} – {len(phien)} phiên")
        for s in phien:
            con = [r for r in cho if r.get("id") not in waiting]
            r, why = ghep_phien(s, c["pub"], con)
            if not r: log(f"      · {s.get('xa', '?')} {s.get('ngay') or '?'} – {why}"); continue
            if them_cap_nhat(r, dhead, prows, waiting, s, c, link, "bài tổng hợp (Gemini)"): n_them += 1
        time.sleep(1.5)
    if full and ok_all: seen["tong_hop|_quet_du"] = TODAY.isoformat()
    return n_them


# ---------------------------------------------------------------- 1. tìm kết quả
def find_results(drows, dhead, prows, seen, waiting):
    todo = []
    for r in drows:
        d = Q.iso(r.get("ngay"))
        if not d or r.get("gia_trung_max") or r.get("id") in waiting: continue
        if r.get("trang_thai") != "Chờ kết quả" or not (0 <= (TODAY - d).days <= MAX_DAYS): continue
        todo.append((d, r))
    last = lambda r: seen.get(f"{r.get('id')}|_lan_tim", "")
    todo.sort(key=lambda x: x[0], reverse=True); todo.sort(key=lambda x: last(x[1]))
    log(f"Phiên đã qua ngày chưa có kết quả: {len(todo)} (xử lý tối đa {MAX_SESSIONS})")
    found, links, texts = 0, {}, {}
    for d, r in todo[:MAX_SESSIONS]:
        if ai_off() or not time_left(0.85): log("⏱ Dừng phần tìm kết quả (hết giờ / hết hạn mức Gemini) – lần sau làm tiếp."); break
        xa = r.get("xa") or ""
        kt = " ".join(tu_khu(r.get("khu"), xa)[:3])
        after, before = (d - timedelta(days=1)).isoformat(), (d + timedelta(days=PUB_WINDOW)).isoformat()
        win = f"after:{after} before:{before}"
        qs = [f'"{xa}" "trúng đấu giá" {win}', f'"{xa}" "đấu giá" đất (trúng OR "thành công" OR "kết quả" OR "thu về") {win}',
              f'"{xa}" "đấu giá" ({REPORT_SITES}) {win}']
        if kt: qs.append(f'"{kt}" "đấu giá" {win}' if " " in kt else f'"{xa}" "đấu giá" {kt} {win}')
        qs += [f'"{o}" "đấu giá" {win}' for o in old_communes(r)[:2]]
        log(f"• {r.get('id')} {xa} {d} – {r.get('khu', '')[:50]}")
        seen[f"{r.get('id')}|_lan_tim"] = TODAY.isoformat()
        sk = lambda u: f"{r.get('id')}|{u}"
        cands = candidates(r, d, qs, sk, seen, d + timedelta(days=PUB_WINDOW))
        if not cands: log("    (không có bài mới)"); continue
        picked = pick_titles(r, cands, "kết quả (giá trúng, số thửa trúng)")
        if picked is None: continue                               # lỗi / hết hạn mức → lần sau
        for c in cands:
            if c not in picked: seen[sk(c["link"])] = TODAY.isoformat()      # tiêu đề Gemini đã loại → không xét lại
        best = None
        for c in picked:
            link = resolve(c, links)
            if not link: continue
            if link in (r.get("link"), r.get("link_thong_bao")): seen[sk(c["link"])] = TODAY.isoformat(); continue
            j = read_article(READ_RESULT, r, c, link, texts)
            if j is None:
                if ai_off(): break
                continue
            seen[sk(c["link"])] = seen[sk(link)] = TODAY.isoformat()
            if not j: continue
            ok = str(j.get("khop", "")).lower() in ("co", "có")
            gmax, sttr = Q.num(j.get("gia_trung_max")), Q.num(j.get("so_thua_trung"))
            dd = Q.iso(j.get("ngay_phien"))
            why = j.get("ly_do", "")
            if ok and dd and abs((dd - d).days) > 3: ok, why = False, f"ngày phiên trong bài {dd} khác {d}"
            if ok and not (gmax or sttr or Q.num(j.get("tong_tien_ty"))) and str(j.get("dau_gia_lai", "")).lower() not in ("co", "có"): ok, why = False, "bài chưa có số liệu kết quả"
            log(f"    {'✓' if ok else '·'} {c['title'][:75]} – {why}")
            if ok:
                if best is None or gmax: best = (c, link, j)
                if gmax: break                                    # mới có kết quả một phần → đọc tiếp bài khác tìm giá trúng
            time.sleep(1.5)
        if not best: continue
        c, link, j = best
        if them_cap_nhat(r, dhead, prows, waiting, j, c, link, "tìm kết quả (Gemini)"): found += 1
    return found


# ---------------------------------------------------------------- 2. tin sau đấu giá
def check_after(drows, dhead, prows, seen, waiting):
    todo = []
    for r in drows:
        d = Q.iso(r.get("ngay"))
        if not d or r.get("trang_thai") != "Đã đấu giá" or r.get("sau_dau_gia") in FINAL_AFTER or r.get("id") in waiting: continue
        if 0 <= (TODAY - d).days <= AFTER_DAYS: todo.append((d, r))
    last = lambda r: seen.get(f"{r.get('id')}|_lan_sau", "")
    todo.sort(key=lambda x: x[0], reverse=True); todo.sort(key=lambda x: last(x[1]))
    log(f"Phiên đã đấu giá cần kiểm tra bỏ cọc / hủy kết quả: {len(todo)} (tối đa {MAX_AFTER})")
    n, links, texts = 0, {}, {}
    for d, r in todo[:MAX_AFTER]:
        if ai_off() or not time_left(): log("⏱ Dừng phần tin sau đấu giá – lần sau làm tiếp."); break
        xa = r.get("xa") or ""
        after = (d - timedelta(days=1)).isoformat()
        qs = [f'"{xa}" đấu giá "bỏ cọc" after:{after}', f'"{xa}" đấu giá "hủy kết quả" after:{after}']
        qs += [f'"{o}" đấu giá "bỏ cọc" after:{after}' for o in old_communes(r)[:1]]
        log(f"• [sau ĐG] {r.get('id')} {xa} {d}")
        seen[f"{r.get('id')}|_lan_sau"] = TODAY.isoformat()
        sk = lambda u: f"{r.get('id')}|sau|{u}"
        cands = candidates(r, d, qs, sk, seen, TODAY)
        if not cands: continue
        picked = pick_titles(r, cands, "tình hình sau phiên (bỏ cọc, hủy kết quả, nộp đủ tiền)")
        if picked is None: continue
        for c in cands:
            if c not in picked: seen[sk(c["link"])] = TODAY.isoformat()
        best = None
        for c in picked:
            link = resolve(c, links)
            if not link: continue
            j = read_article(READ_AFTER, r, c, link, texts)
            if j is None:
                if ai_off(): break
                continue
            seen[sk(c["link"])] = seen[sk(link)] = TODAY.isoformat()
            if not j: continue
            ok = str(j.get("khop", "")).lower() in ("co", "có") and j.get("sau_dau_gia") in ("Bỏ cọc", "Đã hủy kết quả", "Đã nộp đủ tiền", "Đã nộp một phần")
            log(f"    {'✓' if ok else '·'} {j.get('sau_dau_gia') or '-'} – {c['title'][:70]} – {j.get('ly_do', '')}")
            if ok: best = (c, link, j); break
            time.sleep(1.5)
        if not best: continue
        c, link, j = best
        p = {k: r.get(k, "") for k in dhead}
        p["sau_dau_gia"], p["sau_dau_gia_ngay"] = j["sau_dau_gia"], (c["pub"] or TODAY).isoformat()
        if str(j.get("huy_ca_phien", "")).lower() in ("co", "có"): p["trang_thai"] = "Hủy/bỏ cọc"
        add = [x.strip() for x in str(j.get("ghi_chu", "")).split(";") if x.strip() and x.strip() not in (p.get("ghi_chu") or "")]
        if add: p["ghi_chu"] = "; ".join(filter(None, [p.get("ghi_chu"), *add]))
        p.update({"link": link, "nguon": D.src_name(link, c.get("src") or p.get("nguon")), "link_sau_dau_gia": link, "_giu_link": "1",
                  "_cap_nhat_id": r.get("id", ""), "_tieu_de": c["title"], "_ngay_dang": c["pub"].isoformat() if c["pub"] else "",
                  "_ngay_lay": TODAY.isoformat(), "_cach_lay": "tin sau đấu giá (Gemini)", "_da_doc": TODAY.isoformat(),
                  "_tu_dien": "sau_dau_gia,sau_dau_gia_ngay" + (",trang_thai" if p["trang_thai"] == "Hủy/bỏ cọc" else "")})
        prows.append(p); waiting.add(r.get("id")); n += 1
        log(f"    → cập nhật sau đấu giá cho {r.get('id')}: {p['sau_dau_gia']}")
    return n


def main():
    dhead, drows = read_csv(DATA)
    phead, prows = read_csv(PEND)
    seen = Q.load_json(SEEN, {})
    seen = {k: v for k, v in seen.items() if v >= (TODAY - timedelta(days=260)).isoformat()}
    doi, drows, xoa = chuan_hoa(drows)
    if doi: log(f"Chuẩn hóa trạng thái {len(doi)} phiên: " + "; ".join(doi))
    if xoa:
        luu_tru(dhead, xoa)
        ids = {r.get("id") for r in xoa}
        log(f"Xóa {len(xoa)} phiên quá hạn (đã lưu ở data/phien-da-xoa.csv): " + "; ".join(f"{r.get('id')} – {r.get('_ly_do_xoa')}" for r in sorted(xoa, key=lambda x: x.get("id") or "")))
        n0 = len(prows); prows = [p for p in prows if p.get("_cap_nhat_id") not in ids]     # dòng cập nhật cho phiên đã xóa → bỏ
        if n0 - len(prows): log(f"  bỏ {n0 - len(prows)} dòng chờ duyệt đang ghép vào các phiên đã xóa")
    if doi or xoa: write_csv(DATA, dhead, drows)
    if not D.AI_KEY:
        log("⚠ Chưa có GEMINI_API_KEY – bỏ qua phần tìm kết quả / bỏ cọc (tránh ghép nhầm).")
        if xoa: write_csv(PEND, phead or dhead, prows)
        return
    # dọn dòng cập nhật do bản cũ (đọc bằng quy tắc) tạo, chưa duyệt – hay ghép nhầm và chặn việc tìm lại phiên đó
    n0 = len(prows)
    prows = [p for p in prows if not (re.match(r"(tìm kết quả|tin sau đấu giá) \((quy tắc|Gemini), điểm", p.get("_cach_lay") or ""))]
    if n0 - len(prows): log(f"Đã xóa {n0 - len(prows)} dòng cập nhật cũ (bản chấm điểm bằng quy tắc) – các phiên đó sẽ được tìm lại bằng Gemini")
    waiting = {p.get("_cap_nhat_id") for p in prows if p.get("_cap_nhat_id")}
    found = sweep(drows, dhead, prows, seen, waiting)
    found += find_results(drows, dhead, prows, seen, waiting)
    found += check_after(drows, dhead, prows, seen, waiting)
    head = phead or dhead
    for h in dhead + ["sau_dau_gia", "sau_dau_gia_ngay", "link_sau_dau_gia", "link_ket_qua", "nguon_ket_qua", "_giu_link", "link_thong_bao",
                      "_cap_nhat_id", "_tieu_de", "_ngay_dang", "_ngay_lay", "_cach_lay", "_tu_dien", "_da_doc"]:
        if h not in head: head.append(h)
    write_csv(PEND, head, prows)
    Q.save_json(SEEN, seen)
    log(f"Xong: {found} dòng cập nhật (kết quả / sau đấu giá) → cho-duyet.csv · Gemini {D._ai_state['calls']} lượt"
        + (" – đã hết hạn mức, lần sau làm tiếp" if D._ai_state["off"] else ""))


if __name__ == "__main__":
    main()
