import asyncio
import json
from motor.motor_asyncio import AsyncIOMotorClient
from google.cloud import storage
from datetime import datetime

# --- CẤU HÌNH ---
MONGO_URI = "mongodb://34.57.213.13/"
DB_NAME = "glamira"
COLLECTION_NAME = "summary"
GCS_BUCKET = "dec_k20"
GCS_FOLDER = "result"  # Thư mục trên GCS
SERVICE_ACCOUNT = "dec-k20-c8e5357eba09.json"

BATCH_SIZE = 10000  # Cứ 5000 dòng là tạo 1 file mới và đẩy lên ngay

# --- HÀM ÉP KIỂU NGHIÊM NGẶT (Giữ nguyên từ Schema của bạn) ---
def safe_int(val):
    try: return int(float(val)) if val is not None and str(val).strip() != "" else None
    except: return None

def safe_float(val):
    try: return float(val) if val is not None and str(val).strip() != "" else None
    except: return None

def safe_bool(val):
    if val is None: return None
    if isinstance(val, bool): return val
    if isinstance(val, str): return val.lower() == 'true'
    return bool(val)

def safe_str(val):
    return str(val) if val is not None else None

def normalize_strictly(doc):
    # (Hàm này giữ nguyên logic ép kiểu chính xác 100% với schema bạn đã gửi)
    new_doc = {
        "time_stamp": safe_int(doc.get("time_stamp")),
        "ip": safe_str(doc.get("ip")),
        "user_agent": safe_str(doc.get("user_agent")),
        "resolution": safe_str(doc.get("resolution")),
        "user_id_db": safe_str(doc.get("user_id_db")),
        "device_id": safe_str(doc.get("device_id")),
        "api_version": safe_str(doc.get("api_version")),
        "store_id": safe_str(doc.get("store_id")),
        "local_time": safe_str(doc.get("local_time")),
        "show_recommendation": safe_str(doc.get("show_recommendation")),
        "current_url": safe_str(doc.get("current_url")),
        "referrer_url": safe_str(doc.get("referrer_url")),
        "email_address": safe_str(doc.get("email_address")),
        "recommendation": safe_bool(doc.get("recommendation")),
        "utm_source": safe_bool(doc.get("utm_source")),
        "utm_medium": safe_bool(doc.get("utm_medium")),
        "collection": safe_str(doc.get("collection")),
        "product_id": safe_str(doc.get("product_id")),
        "cat_id": safe_str(doc.get("cat_id") or doc.get("category id")),
        "collect_id": safe_str(doc.get("collect_id")),
        "viewing_product_id": safe_str(doc.get("viewing_product_id")),
        "recommendation_product_id": safe_str(doc.get("recommendation_product_id")),
        "recommendation_product_position": safe_int(doc.get("recommendation_product_position")),
        "price": safe_str(doc.get("price")),
        "currency": safe_str(doc.get("currency")),
        "is_paypal": safe_bool(doc.get("is_paypal")),
        "key_search": safe_str(doc.get("key_search")),
        "order_id": safe_float(doc.get("order_id")),
        "recommendation_clicked_position": safe_int(doc.get("recommendation_clicked_position"))
    }
    
    # Xử lý option mảng top-level
    raw_opt = doc.get("option", [])
    if isinstance(raw_opt, dict): raw_opt = [raw_opt]
    new_doc["option"] = [{
        "option_label": safe_str(o.get("option_label")),
        "option_id": safe_str(o.get("option_id")),
        "value_label": safe_str(o.get("value_label")),
        "value_id": safe_str(o.get("value_id")),
        "alloy": safe_str(o.get("alloy")), "diamond": safe_str(o.get("diamond")),
        "shapediamond": safe_str(o.get("shapediamond")), "quality": safe_str(o.get("quality")),
        "quality_label": safe_str(o.get("quality_label")), "stone": safe_str(o.get("stone")),
        "pearlcolor": safe_str(o.get("pearlcolor")), "finish": safe_str(o.get("finish")),
        "price": safe_str(o.get("price")), "category_id": safe_str(o.get("category_id") or o.get("category id")),
        "Kollektion": safe_str(o.get("Kollektion")), "kollektion_id": safe_str(o.get("kollektion_id"))
    } for o in raw_opt if isinstance(o, dict)]

    # Xử lý cart_products
    raw_cart = doc.get("cart_products", [])
    if isinstance(raw_cart, dict): raw_cart = [raw_cart]
    new_doc["cart_products"] = [{
        "product_id": safe_int(c.get("product_id")),
        "amount": safe_int(c.get("amount")),
        "option": [{
            "option_label": safe_str(so.get("option_label")),
            "option_id": safe_int(so.get("option_id")),
            "value_label": safe_str(so.get("value_label")),
            "value_id": safe_int(so.get("value_id"))
        } for so in (c.get("option") if isinstance(c.get("option"), list) else ([c.get("option")] if isinstance(c.get("option"), dict) else []))],
        "price": safe_str(c.get("price")),
        "currency": safe_str(c.get("currency"))
    } for c in raw_cart if isinstance(c, dict)]

    return new_doc

# --- HÀM TẢI LÊN GCS THEO LÔ ---
def upload_to_gcs(bucket_name, data_string, destination_blob_name):
    client = storage.Client.from_service_account_json(SERVICE_ACCOUNT)
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(destination_blob_name)
    blob.upload_from_string(data_string, content_type='application/x-jsonlines')
    print(f"✅ Đã tải lên: {destination_blob_name}")

async def main():
    mongo_client = AsyncIOMotorClient(MONGO_URI)
    collection = mongo_client[DB_NAME][COLLECTION_NAME]
    
    cursor = collection.find({})
    
    batch_records = []
    file_index = 1
    total_count = 0
    
    loop = asyncio.get_event_loop()
    tasks = [] # Để theo dõi các tiến trình upload chạy ngầm

    print(f"🚀 Bắt đầu crawl và upload theo batch {BATCH_SIZE}...")

    async for document in cursor:
        # Chuẩn hóa ngay lập tức
        clean_doc = normalize_strictly(document)
        batch_records.append(json.dumps(clean_doc, ensure_ascii=False))
        
        total_count += 1
        
        # Khi đủ 1 batch
        if len(batch_records) >= BATCH_SIZE:
            # Tạo nội dung JSONL
            content = "\n".join(batch_records) + "\n"
            blob_name = f"{GCS_FOLDER}/part_{file_index:04d}.jsonl"
            
            # Chạy upload trong thread riêng (non-blocking)
            task = loop.run_in_executor(None, upload_to_gcs, GCS_BUCKET, content, blob_name)
            tasks.append(task)
            
            # Reset batch
            batch_records = []
            file_index += 1
            print(f"📡 Đã chuẩn bị batch {file_index-1}. Tổng dòng đã xử lý: {total_count}")

    # Tải lên phần dư cuối cùng
    if batch_records:
        content = "\n".join(batch_records) + "\n"
        blob_name = f"{GCS_FOLDER}/part_{file_index:04d}.jsonl"
        await loop.run_in_executor(None, upload_to_gcs, GCS_BUCKET, content, blob_name)

    # Đợi tất cả các task upload hoàn thành
    if tasks:
        await asyncio.gather(*tasks)

    print(f"🏁 TẤT CẢ HOÀN TẤT. Tổng cộng {total_count} dòng, chia làm {file_index} files.")

if __name__ == "__main__":
    asyncio.run(main())
