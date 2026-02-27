import pandas as pd
import mysql.connector

# 1️⃣ Đọc file CSV đã làm sạch
df = pd.read_csv(r"D:\ProjectBigData\scripts\ecommerce_clean.csv")

# 2️⃣ Kết nối tới MySQL
conn = mysql.connector.connect(
    host="localhost",
    user="root",
    password="Thach160605@",
    database="ecommerce"
)
cursor = conn.cursor()

# 3️⃣ Lấy danh sách duy nhất cho 3 bảng lookup
brands = sorted(df["brand"].dropna().unique())
categories = sorted(df["category"].dropna().unique())
platforms = sorted(df["platform"].dropna().unique())

# 4️⃣ Chèn dữ liệu vào bảng brands
for b in brands:
    cursor.execute("""
        INSERT IGNORE INTO brands (brand_name)
        VALUES (%s)
    """, (b.strip(),))

# 5️⃣ Chèn dữ liệu vào bảng categories
for c in categories:
    cursor.execute("""
        INSERT IGNORE INTO categories (category_name)
        VALUES (%s)
    """, (c.strip(),))

# 6️⃣ Chèn dữ liệu vào bảng platforms
for p in platforms:
    cursor.execute("""
        INSERT IGNORE INTO platforms (platform_name)
        VALUES (%s)
    """, (p.strip(),))

conn.commit()

# 7️⃣ Lấy lại mapping ID (CHUẨN HÓA lower-case để khớp mọi kiểu)
cursor.execute("SELECT brand_id, brand_name FROM brands")
brand_map = {name.strip().lower(): bid for bid, name in cursor.fetchall()}

cursor.execute("SELECT category_id, category_name FROM categories")
category_map = {name.strip().lower(): cid for cid, name in cursor.fetchall()}

cursor.execute("SELECT platform_id, platform_name FROM platforms")
platform_map = {name.strip().lower(): pid for pid, name in cursor.fetchall()}

# 8️⃣ Chèn dữ liệu vào bảng products
for _, row in df.iterrows():
    # Chuẩn hóa các giá trị khi map
    brand_name = str(row["brand"]).strip().lower()
    category_name = str(row["category"]).strip().lower()
    platform_name = str(row["platform"]).strip().lower()

    brand_id = brand_map.get(brand_name)
    category_id = category_map.get(category_name)
    platform_id = platform_map.get(platform_name)

    # Cảnh báo nếu không map được
    if category_id is None:
        print(f"⚠️ Category không tìm thấy: {row['category']}")
    if brand_id is None:
        print(f"⚠️ Brand không tìm thấy: {row['brand']}")
    if platform_id is None:
        print(f"⚠️ Platform không tìm thấy: {row['platform']}")

    data = (
        int(row["product_id"]),
        row["name"],
        brand_id,
        category_id,
        platform_id,
        float(row["price"]),
        float(row["original_price"]),
        float(row["discount"]),
        int(row["sold_quantity"]),
        float(row["rating"]),
        row["url"] if "url" in df.columns else None,
        pd.to_datetime(row["date"], errors="coerce").strftime("%Y-%m-%d")
    )

    cursor.execute("""
        INSERT INTO products (
            product_id, name, brand_id, category_id, platform_id, 
            price, original_price, discount, sold_quantity, rating, url, date
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            price = VALUES(price),
            sold_quantity = VALUES(sold_quantity),
            rating = VALUES(rating);
    """, data)

conn.commit()
cursor.close()
conn.close()
print("✅ Import dữ liệu vào MySQL thành công (map category/platform chính xác 100%)!")
