"""
pCloud'daki 9. Hukuk Dairesi klasörünü ve checkpoint'i kontrol et
"""
import sys
import os
from pathlib import Path
import json
import requests

# adalet.py'yi import et
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from adalet import YargitayScraperSQLite

def main():
    print("=" * 70)
    print("9. Hukuk Dairesi pCloud Klasörü ve Checkpoint Kontrolü")
    print("=" * 70)
    
    scraper = YargitayScraperSQLite()
    
    # 9. Hukuk Dairesi için pCloud path'i
    temp_decision_data = {
        'metadata': {
            'daire': '9. Hukuk Dairesi'
        }
    }
    pcloud_path = scraper.get_pcloud_path(temp_decision_data)
    folder_path = '/'.join(pcloud_path.split('/')[:-1])
    
    print(f"\n📁 Klasör Path: {folder_path}")
    
    # Klasör içeriğini listele
    try:
        folder_id = scraper.pcloud_ensure_folder(folder_path)
        if folder_id:
            response = requests.get(
                f"{scraper.pcloud_api_url}/listfolder",
                params={
                    'auth': scraper.pcloud_auth_token,
                    'folderid': folder_id
                },
                timeout=30
            )
            
            if response.status_code == 200:
                data = response.json()
                if data.get('result') == 0:
                    contents = data.get('metadata', {}).get('contents', [])
                    print(f"\n📂 Klasör İçeriği ({len(contents)} öğe):")
                    for item in contents:
                        name = item.get('name', '')
                        is_folder = item.get('isfolder', 0) == 1
                        size = item.get('size', 0)
                        size_mb = size / (1024 * 1024) if size > 0 else 0
                        modified = item.get('modified', '')
                        
                        item_type = "📁 Klasör" if is_folder else "📄 Dosya"
                        print(f"   {item_type}: {name}")
                        if not is_folder:
                            print(f"      └─ Boyut: {size_mb:.2f} MB")
                            print(f"      └─ Değiştirilme: {modified}")
    except Exception as e:
        print(f"\n❌ Klasör listesi alınamadı: {e}")
        import traceback
        traceback.print_exc()
    
    # Checkpoint'i kontrol et
    print(f"\n🔍 Checkpoint kontrol ediliyor...")
    checkpoint_name = "adaletcheckpoint.json"
    checkpoint_path = f"{scraper.pcloud_checkpoint_path}/{checkpoint_name}"
    
    try:
        downloaded_checkpoint = scraper.pcloud_download_checkpoint(checkpoint_name)
        if downloaded_checkpoint and downloaded_checkpoint.exists():
            with open(downloaded_checkpoint, 'r', encoding='utf-8') as f:
                checkpoint_data = json.load(f)
            
            print(f"✅ Checkpoint bulundu")
            
            # 9. Hukuk Dairesi bilgilerini bul
            mahkemeler = checkpoint_data.get('mahkemeler', {})
            print(f"\n📊 Checkpoint'teki Mahkeme Bilgileri:")
            
            # "9" ile başlayan checkpoint prefix'leri bul
            for prefix, info in mahkemeler.items():
                if '9' in prefix or 'Hukuk' in str(info):
                    print(f"   └─ {prefix}: {info}")
            
            # Tüm mahkemeleri göster
            print(f"\n📋 Tüm Mahkemeler ({len(mahkemeler)}):")
            for prefix, info in list(mahkemeler.items())[:20]:  # İlk 20
                print(f"   └─ {prefix}: {info}")
            if len(mahkemeler) > 20:
                print(f"   ... ve {len(mahkemeler) - 20} tane daha")
            
            # Toplam istatistikler
            print(f"\n📈 Genel İstatistikler:")
            print(f"   └─ Toplam Kaydedilen: {checkpoint_data.get('total_saved', 0):,}")
            print(f"   └─ Toplam İşlenen: {checkpoint_data.get('total_processed', 0):,}")
            print(f"   └─ Atlanan Kararlar: {len(checkpoint_data.get('skipped_decisions', [])):,}")
            print(f"   └─ Başarısız Kayıtlar: {len(checkpoint_data.get('failed_save_decisions', [])):,}")
        else:
            print(f"⚠️  Checkpoint bulunamadı")
    except Exception as e:
        print(f"\n❌ Checkpoint kontrolü hatası: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()

