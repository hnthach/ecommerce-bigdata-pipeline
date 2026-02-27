import pandas as pd
import json
import re

# === Đọc file JSON gốc của Tiki ===
with open("data/tiki_all_products_2025-10-22.json", "r", encoding="utf-8") as f:
    data = json.load(f)

# === Đưa vào DataFrame ===
df = pd.DataFrame(data)

# === Giữ lại cột cần thiết ===
df = df[[
    "product_id", "name", "brand", "category",
    "price", "original_price", "discount",
    "sold_quantity", "rating", "platform", "date", "url"
]]

# === Hàm làm sạch văn bản an toàn cho HDFS ===
def clean_text(text: str) -> str:
    if pd.isna(text):
        return ""
    text = str(text)

    # 1️⃣ Xóa ký tự xuống dòng, tab, carriage return
    text = re.sub(r"[\n\r\t]+", " ", text)

    # 2️⃣ Thay ký tự '|' (phân tách HDFS) bằng dấu '-'
    text = text.replace("|", "-")

    # 3️⃣ Thay dấu nháy kép bằng nháy đơn (tránh lỗi CSV)
    text = text.replace('"', "'")

    # 4️⃣ Xóa ký tự điều khiển hoặc không in được (ASCII 0-31)
    text = re.sub(r"[\x00-\x1f\x7f]", " ", text)

    # 5️⃣ Chuẩn hóa khoảng trắng dư thừa
    text = re.sub(r"\s+", " ", text).strip()

    # 6️⃣ (Tùy chọn) Giới hạn độ dài để tránh lỗi DB (nếu tên quá dài)
    return text[:490]

# === Áp dụng làm sạch cho cột name ===
df["name"] = df["name"].apply(clean_text)

# === Làm sạch dữ liệu ===
df["brand"] = df["brand"].fillna("Unknown")
df["rating"] = df["rating"].fillna(0)
df["price"] = pd.to_numeric(df["price"], errors="coerce")
df["sold_quantity"] = df["sold_quantity"].fillna(0).astype(int)

# === (Tuỳ chọn nâng cao) Loại sản phẩm bất thường ===
df = df[df["price"] > 10000]  # bỏ sản phẩm giá 0 hoặc lỗi
df = df[df["rating"] <= 5]    # giới hạn rating hợp lệ

# === Xoá trùng & dòng lỗi ===
df = df.drop_duplicates(subset=["product_id"])
df = df.dropna(subset=["price", "name"])

# === Xuất ra CSV sạch ===
df.to_csv("tiki_clean.csv", index=False, encoding="utf-8-sig")

print(f"✅ Đã làm sạch {len(df)} dòng dữ liệu, lưu vào tiki_clean.csv")
