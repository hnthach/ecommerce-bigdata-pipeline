import httpx
import csv, json, os, datetime, time, random
from urllib.parse import quote_plus
import certifi

# ===============================
# ⚙️ Cấu hình
# ===============================
COOKIES = '__wpkreporterwid_=8e976a16-2485-47a2-b00d-0a46c56694d3; t_fv=1759745352733; t_uid=nkJZMBZQSTM59iL4GBBW9OWfPo7tVZVr; hng=VN|en|VND|704; userLanguageML=en; lwrid=AgGZuP8kihanUS95M1QyX39uIwDz; cna=SYNqIfDDQXICAXsV6sOY4+AC; lzd_cid=70e31e48-85da-461c-949f-c0e19ddfe56a; __itrace_wid=5689b1b7-ec36-4e0e-91d3-258e36b32a82; EGG_SESS=S_Gs1wHo9OvRHCMp98md7F6iJ_EtbceMbAkX_Whs8B6x0XmBomWse14lbFiUjMYhAoiitVPAKDrCYX2ooyBn8PvmFO38Yo2wKgl2vyYw9QJT-NHG7ZHyprOHsMqfgHhCgZ_ROvb265NaCcAJAF-jhWWDi16ey99pfz-UFciVrVw=; xlly_s=1; t_sid=WS0BYtVqKNSNijF1c6Y0em3jTDFCiHR8; utm_channel=NA; undefined_click_time=1761293062721; lzd_sid=1d29cc8334b188d25acf689579e72e94; _tb_token_=e33e9580851f8; _m_h5_tk=6f4ad4efd74b6ed8ce5a979459f39ed8_1761300983172; _m_h5_tk_enc=b0ebb5fba7a974ec754db403dbc1c766; lwrtk=AAIEaPujhpRmyrvdpGHGfM3rjEDXcR+hp5wvy/Smqm5GejAU4msm7SE=; isg=BCcnEhosA8V2vIdRfI3PFyEjtlvxrPuOuSIMAfmVirbd6EWqAH3V3uWrCvD2ANMG; tfstk=fm5qCMTJlSFqzYqjdnRZ8xPD6ZRvQBEIi1t6SNbMlnxmGjiGUgIZ5rETHTkG43K65IZtsh7dWnx_XC1z_FYZnmAMn4mkJEvGfh_b7qCPYfGbD-Qi_COgAkNQOa8X6CqC-VRRwmLM8hV6nd0uaiXv4kNQOZ2DkC_uA1iWqrpeSCYDjCcuzFYqoCvmsb4ySFimIjjGrfteJJDU_Kqh-3XfwNsqRr6H4fcE2Evm4ZHs1f1euK5Go382u_82uHJiN9Jlig_GGsp8NbdOP9SNIMqShnXe8gJC3klVYiLG4I13W-pJI15wyTEZQHWGl9BMUrVczI-2I_soRYdVIiCwHtuTJaAc29Kpn8EJzs1BQHprqob5znvFQgPtXUvrK1BqjAJDyU-QzzlR8iLk_Ye8hAH9HTLyArUxBApDyU-QzzktBKdJzHaYk; epssw=10*ja5ss6VDK0WKzWXbb-xQQvFFmRicSCuLoWAXs7Dob-xQt-XbU7s36zKsssu0U-XQb-xbNds76UYwsFKsD_yWGG6-_H-fXxfYa_rfsdxk6WOOD-SYOy3SgW6l1ndeXO4sTHvwzFsdQSsJJMLcqChC0nFOOXU4Or_2QupMOP2H8suqOD_UIoAbBBdGP5F8X_azY-QNo3BaYsnlOW4lwHKdg4s1hoq5X6CMO-Xb2dlsjmUssRD5J6St-m_SUWieb-J_ftOtsVJZsh-QjtiNv4SbnmVKOWEKbMOjjsh26gGViM1t9EADhWN_A4FnUdbXaJ_MA4gK886K4BzHRs..'

# 🔧 Loại bỏ ký tự Unicode trong cookie để tránh lỗi encode
COOKIES = COOKIES.encode("ascii", "ignore").decode("ascii")

HEADERS = {
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/141.0.0.0 Safari/537.36",
    "accept": "application/json, text/plain, */*",
    "x-requested-with": "XMLHttpRequest",
    "referer": "https://www.lazada.vn/",
    "origin": "https://www.lazada.vn",
    "cookie": COOKIES
}

CATEGORIES = {
    "Điện thoại & Laptop": "điện thoại",
    "Gia dụng - Nhà bếp": "gia dụng nhà bếp",
    "Mỹ phẩm - Chăm sóc cá nhân": "mỹ phẩm",
    "Thời trang - Phụ kiện": "phụ kiện thời trang"
}

# ===============================
# 🕸️ Hàm cào từng danh mục
# ===============================
def crawl_category(client, category_name, keyword, max_pages=10):
    products = []
    today = datetime.date.today().strftime("%Y-%m-%d")
    q = quote_plus(keyword)
    for page in range(1, max_pages + 1):
        url = f"https://www.lazada.vn/catalog/?_keyori=ss&ajax=true&from=search&page_type=search&q={q}&page={page}"
        try:
            r = client.get(url)
            if "application/json" not in r.headers.get("content-type", ""):
                print(f"⚠️ {category_name} - Trang {page}: không phải JSON ({r.headers.get('content-type')})")
                continue

            data = r.json()
            items = data.get("mods", {}).get("listItems", [])
            if not items:
                print(f"⛔ Hết sản phẩm ở trang {page}")
                break

            for it in items:
                try:
                    price = float(it.get("price", 0) or 0)
                    orig = float(it.get("originalPrice", 0) or 0)
                    discount = round((1 - price / orig) * 100, 2) if orig > 0 else 0
                except:
                    price, orig, discount = 0, 0, 0

                products.append({
                    "product_id": it.get("itemId"),
                    "name": it.get("name"),
                    "brand": it.get("brandName", "No Brand"),
                    "category": category_name,
                    "price": price,
                    "original_price": orig,
                    "discount_percent": discount,
                    "sold_quantity": it.get("itemSoldCntShow", ""),
                    "rating": it.get("ratingScore", ""),
                    "url": f"https://www.lazada.vn/products/{it.get('itemId')}.html",
                    "thumbnail_url": it.get("image"),
                    "platform": "Lazada",
                    "date": today
                })
            print(f"✅ {category_name} - Trang {page}: {len(items)} sản phẩm")
            time.sleep(random.uniform(1.0, 1.8))
        except Exception as e:
            print(f"❌ Lỗi {category_name} - Trang {page}: {e}")
            time.sleep(2)
    return products

# ===============================
# 💾 Lưu file (đồng nhất với Tiki)
# ===============================
def save_data(data, filename):
    os.makedirs("scripts/data", exist_ok=True)
    csv_path = f"scripts/data/{filename}.csv"
    json_path = f"scripts/data/{filename}.json"
    if data:
        with open(csv_path, "w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    return csv_path, json_path

# ===============================
# 🚀 Main
# ===============================
def main():
    print("=== Bắt đầu thu thập dữ liệu Lazada (HTTP/2 stable) ===")
    all_products = []
    today = datetime.date.today().strftime("%Y-%m-%d")

    with httpx.Client(http2=True, headers=HEADERS, timeout=60, verify=certifi.where()) as client:
        for cat, key in CATEGORIES.items():
            print(f"\n🛒 Cào danh mục: {cat}")
            data = crawl_category(client, cat, key, max_pages=25)
            all_products.extend(data)
            fname = f"lazada_{cat.replace(' ', '_')}_{today}"
            save_data(data, fname)
            print(f"💾 Đã lưu {len(data)} sản phẩm → {fname}.csv")

    if all_products:
        save_data(all_products, f"lazada_all_products_{today}")
        print(f"\n🎉 Hoàn thành: {len(all_products)} sản phẩm!")

if __name__ == "__main__":
    main()
