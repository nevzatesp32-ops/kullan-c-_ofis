import sqlite3
import os
import json
import math
from pathlib import Path

def create_checkpoint():
    # Veritabanı klasörü
    yargitay_path = r"C:\Users\HP\Desktop\adalet\Yargıtay"

    mahkemeler = {}

    # Tüm decisions.db dosyalarını tara
    for root, dirs, files in os.walk(yargitay_path):
        if 'decisions.db' in files:
            db_path = os.path.join(root, 'decisions.db')

            # Mahkeme adını path'ten çıkar
            mahkeme_adi = os.path.basename(root)

            try:
                # Veritabanına bağlan
                conn = sqlite3.connect(db_path, timeout=5.0)
                cursor = conn.cursor()

                # Toplam karar sayısını al
                cursor.execute("SELECT COUNT(*) FROM decisions")
                count = cursor.fetchone()[0]

                conn.close()

                # max_page hesapla
                max_page = math.ceil(count / 10)

                mahkemeler[mahkeme_adi.lower().replace(' ', '_').replace('ç', 'c').replace('ğ', 'g').replace('ı', 'i').replace('ö', 'o').replace('ş', 's').replace('ü', 'u')] = {
                    'last_page': max_page  # Tamamlanmış olarak işaretle
                }

                print(f"{mahkeme_adi}: {count} karar, max_page = {max_page}")

            except Exception as e:
                print(f"Hata {mahkeme_adi}: {e}")
                continue

    # Checkpoint oluştur
    checkpoint = {
        "current_mahkeme_index": 0,
        "current_mahkeme_name": "Büyük Genel Kurulu",
        "current_checkpoint_prefix": "buyuk_genel_kurulu",
        "total_saved": 0,
        "total_processed": 0,
        "skipped_decisions": [],
        "skipped_pages": [],
        "failed_save_decisions": [],
        "corrupted_db_files": [],
        "mahkemeler": mahkemeler
    }

    # Checkpoint'i kaydet
    checkpoint_path = r"C:\Users\HP\Desktop\adalet\checkpoints\adaletcheckpoint.json"
    with open(checkpoint_path, 'w', encoding='utf-8') as f:
        json.dump(checkpoint, f, indent=2, ensure_ascii=False)

    print(f"\nCheckpoint kaydedildi: {checkpoint_path}")
    print(f"Toplam {len(mahkemeler)} mahkeme işlendi")

if __name__ == "__main__":
    create_checkpoint()
