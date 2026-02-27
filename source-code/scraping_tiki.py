import requests
import csv
import json
import time
import datetime
import random
import os
import concurrent.futures
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Cấu hình
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json",
    "Referer": "https://tiki.vn/",
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
    "Accept-Encoding": "gzip, deflate, br",
}

CATEGORIES = {
    "Điện_thoại_Laptop": 1789,
    "Gia_dung_Nha_bep": 4221,
    "My_pham_Cham_soc_ca_nhan": 1520,
    "Thoi_trang_Phu_kien": 915
}


# Tạo session tái sử dụng với retry strategy
def create_session():
    session = requests.Session()
    retry_strategy = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=[429, 500, 502, 503, 504],
    )
    adapter = HTTPAdapter(max_retries=retry_strategy, pool_connections=100, pool_maxsize=100)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    session.headers.update(HEADERS)
    return session


# Sử dụng session global
SESSION = create_session()


def get_product_detail(product_id):
    """Lấy thông tin chi tiết sản phẩm với timeout ngắn hơn"""
    try:
        url = f"https://tiki.vn/api/v2/products/{product_id}"
        response = SESSION.get(url, timeout=5)  # Giảm timeout
        if response.status_code == 200:
            data = response.json()
            brand = data.get("brand", {}).get("name", "No Brand")
            description = data.get("short_description", "") or data.get("description", "") or "Không có mô tả"
            return brand, description
    except:
        pass
    return "No Brand", "Không có mô tả"


def get_product_details_batch(product_ids):
    """Lấy thông tin chi tiết cho nhiều sản phẩm cùng lúc"""
    results = {}

    def fetch_single(product_id):
        try:
            url = f"https://tiki.vn/api/v2/products/{product_id}"
            response = SESSION.get(url, timeout=5)
            if response.status_code == 200:
                data = response.json()
                brand = data.get("brand", {}).get("name", "No Brand")
                description = data.get("short_description", "") or data.get("description", "") or "Không có mô tả"
                return product_id, (brand, description)
        except:
            pass
        return product_id, ("No Brand", "Không có mô tả")

    # Sử dụng thread pool để lấy nhiều sản phẩm cùng lúc
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
        future_to_id = {executor.submit(fetch_single, pid): pid for pid in product_ids}
        for future in concurrent.futures.as_completed(future_to_id):
            product_id, details = future.result()
            results[product_id] = details

    return results


def process_product_batch(items):
    """Xử lý một batch sản phẩm"""
    products = []
    today = datetime.date.today().strftime("%Y-%m-%d")

    # Lấy thông tin chi tiết cho tất cả sản phẩm trong batch
    product_ids = [item.get("id") for item in items if item.get("id")]
    detail_map = get_product_details_batch(product_ids)

    for item in items:
        product_id = item.get("id")
        brand, description = detail_map.get(product_id, ("No Brand", "Không có mô tả"))

        # Nếu không có thông tin chi tiết, thử lấy từ dữ liệu cơ bản
        if brand == "No Brand":
            brand = item.get("brand", {}).get("name", "No Brand") if isinstance(item.get("brand"), dict) else "No Brand"

        if not description:
            description = item.get("short_description", "") or "Không có mô tả"

        sold = item.get("quantity_sold", {}).get("value", 0) if isinstance(item.get("quantity_sold"), dict) else 0

        product = {
            "product_id": product_id,
            "name": item.get("name"),
            "brand": brand,
            "category": "",  # sẽ được điền sau
            "price": item.get("price"),
            "original_price": item.get("original_price"),
            "discount": item.get("discount", 0),
            "sold_quantity": sold,
            "rating": item.get("rating_average", 0),
            "review_count": item.get("review_count", 0),
            "description": description[:500],  # Giới hạn độ dài mô tả
            "url": f"https://tiki.vn/{item.get('url_path', '')}",
            "thumbnail_url": item.get("thumbnail_url", ""),
            "platform": "Tiki",
            "date": today
        }
        products.append(product)

    return products


def crawl_category_optimized(category_name, category_id, max_pages=50):
    """Cào dữ liệu từ một danh mục với tốc độ tối ưu"""
    products = []

    # Thử lấy nhiều sản phẩm hơn mỗi trang nếu API hỗ trợ
    for page in range(1, max_pages + 1):
        url = f"https://tiki.vn/api/personalish/v1/blocks/listings?limit=100&page={page}&category={category_id}"

        try:
            response = SESSION.get(url, timeout=8)
            if response.status_code != 200:
                if response.status_code == 404:
                    break  # Hết trang
                continue

            data = response.json().get("data", [])
            if not data:
                break  # Hết dữ liệu

            # Xử lý batch sản phẩm
            batch_products = process_product_batch(data)

            # Thêm category name cho tất cả sản phẩm
            for product in batch_products:
                product["category"] = category_name

            products.extend(batch_products)

            print(f"{category_name} - Trang {page}: {len(data)} sản phẩm")

            # Giảm thời gian chờ ngẫu nhiên
            if page % 5 == 0:  # Chỉ sleep mỗi 5 trang
                time.sleep(random.uniform(0.1, 0.3))

        except Exception as e:
            print(f"Lỗi: {category_name} - trang {page}: {e}")
            time.sleep(1)  # Giảm thời gian chờ khi lỗi

    return products


def crawl_category_fast(category_name, category_id, max_pages=30):
    """Phiên bản cực nhanh - bỏ qua chi tiết sản phẩm"""
    products = []
    today = datetime.date.today().strftime("%Y-%m-%d")

    for page in range(1, max_pages + 1):
        url = f"https://tiki.vn/api/personalish/v1/blocks/listings?limit=100&page={page}&category={category_id}"

        try:
            response = SESSION.get(url, timeout=5)
            if response.status_code != 200:
                break

            data = response.json().get("data", [])
            if not data:
                break

            for item in data:
                brand = item.get("brand", {}).get("name", "No Brand") if isinstance(item.get("brand"),
                                                                                    dict) else "No Brand"
                description = item.get("short_description", "") or "Không có mô tả"
                sold = item.get("quantity_sold", {}).get("value", 0) if isinstance(item.get("quantity_sold"),
                                                                                   dict) else 0

                product = {
                    "product_id": item.get("id"),
                    "name": item.get("name"),
                    "brand": brand,
                    "category": category_name,
                    "price": item.get("price"),
                    "original_price": item.get("original_price"),
                    "discount": item.get("discount", 0),
                    "sold_quantity": sold,
                    "rating": item.get("rating_average", 0),
                    "review_count": item.get("review_count", 0),
                    "description": description[:300],
                    "url": f"https://tiki.vn/{item.get('url_path', '')}",
                    "thumbnail_url": item.get("thumbnail_url", ""),
                    "platform": "Tiki",
                    "date": today
                }
                products.append(product)

            print(f"{category_name} - Trang {page}: {len(data)} sản phẩm")

        except Exception as e:
            print(f"Lỗi: {category_name} - trang {page}: {e}")

    return products


def save_data(data, filename):
    """Lưu dữ liệu ra file"""
    os.makedirs("data", exist_ok=True)

    if not data:
        print(f"Không có dữ liệu để lưu cho {filename}")
        return None, None

    # Lưu CSV
    csv_path = f"data/{filename}.csv"
    try:
        with open(csv_path, "w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
    except Exception as e:
        print(f"Lỗi khi lưu CSV: {e}")
        csv_path = None

    # Lưu JSON
    json_path = f"data/{filename}.json"
    try:
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"Lỗi khi lưu JSON: {e}")
        json_path = None

    return csv_path, json_path


def main():
    print("Bắt đầu thu thập dữ liệu từ Tiki (phiên bản tối ưu)...")

    mode = input("Chọn chế độ (1: Nhanh, 2: Đầy đủ): ").strip()

    all_products = []
    today = datetime.date.today().strftime("%Y-%m-%d")

    for category_name, category_id in CATEGORIES.items():
        print(f"\nĐang xử lý: {category_name}")

        if mode == "1":
            category_products = crawl_category_fast(category_name, category_id)
        else:
            category_products = crawl_category_optimized(category_name, category_id)

        all_products.extend(category_products)

        # Lưu từng danh mục
        if category_products:
            safe_category_name = category_name.replace(' ', '_').replace('-', '_')
            filename = f"tiki_{safe_category_name}_{today}"
            csv_path, json_path = save_data(category_products, filename)
            print(f"Đã lưu: {len(category_products)} sản phẩm")
            if csv_path:
                print(f"CSV: {csv_path}")
            if json_path:
                print(f"JSON: {json_path}")

    # Lưu tất cả sản phẩm
    if all_products:
        csv_path, json_path = save_data(all_products, f"tiki_all_products_{today}")
        print(f"\n✅ Hoàn thành: {len(all_products)} sản phẩm")
        if csv_path:
            print(f"CSV: {csv_path}")
        if json_path:
            print(f"JSON: {json_path}")


if __name__ == "__main__":
    main()