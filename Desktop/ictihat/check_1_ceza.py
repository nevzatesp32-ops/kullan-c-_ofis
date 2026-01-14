"""
1. Ceza Dairesi veritabanındaki karar sayısını kontrol et
"""
import sys
import os
from pathlib import Path
import sqlite3
import tempfile

# adalet.py'yi import et
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from adalet import YargitayScraperSQLite

def main():
    print("=" * 70)
    print("1. Ceza Dairesi Veritabanı Karar Sayısı Kontrolü")
    print("=" * 70)
    
    scraper = YargitayScraperSQLite()
    
    # 1. Ceza Dairesi için pCloud path'i oluştur
    temp_decision_data = {
        'metadata': {
            'daire': '1. Ceza Dairesi'
        }
    }
    pcloud_path = scraper.get_pcloud_path(temp_decision_data)
    print(f"\n📁 pCloud Path: {pcloud_path}")
    
    # Local temp path
    local_db_path = scraper.get_temp_db_path(pcloud_path)
    print(f"📁 Local Path: {local_db_path}")
    
    # pCloud'dan güncel veritabanını indir (cache'i bypass et)
    print(f"\n🔄 pCloud'dan güncel veritabanı indiriliyor (cache bypass)...")
    
    if scraper.pcloud_enabled:
        # Cache'i temizle ve pCloud'dan indir
        if pcloud_path in scraper.db_file_cache:
            del scraper.db_file_cache[pcloud_path]
        
        # Eğer lokal dosya varsa sil (güncel dosyayı almak için)
        if local_db_path.exists():
            try:
                local_db_path.unlink()
                print(f"  🔄 Eski lokal dosya silindi, pCloud'tan güncel dosya indiriliyor...")
            except:
                pass
        
        downloaded_path = scraper.pcloud_download_file(pcloud_path)
        if downloaded_path and downloaded_path.exists():
            file_size = downloaded_path.stat().st_size / (1024 * 1024)  # MB
            print(f"✅ Veritabanı pCloud'dan indirildi: {downloaded_path}")
            print(f"   └─ Dosya Boyutu: {file_size:.2f} MB")
            local_db_path = downloaded_path
        else:
            print(f"❌ Veritabanı pCloud'da bulunamadı veya indirilemedi")
            if local_db_path.exists():
                print(f"⚠️  Local veritabanı kullanılacak (eski olabilir)")
            else:
                return
    else:
        print(f"❌ pCloud devre dışı")
        if not local_db_path.exists():
            print(f"❌ Local veritabanı da bulunamadı")
            return
        else:
            print(f"⚠️  Local veritabanı kullanılacak (eski olabilir)")
    
    # pCloud'daki dosya bilgilerini kontrol et
    print(f"\n🔍 pCloud'daki dosya bilgileri kontrol ediliyor...")
    try:
        import requests
        path_parts = pcloud_path.split('/')
        file_name = path_parts[-1]
        folder_path = '/'.join(path_parts[:-1])
        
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
                    for item in contents:
                        if item.get('name') == file_name and item.get('isfolder', 0) == 0:
                            file_size_mb = item.get('size', 0) / (1024 * 1024)
                            modified = item.get('modified', '')
                            print(f"   └─ pCloud Dosya Boyutu: {file_size_mb:.2f} MB")
                            if modified:
                                print(f"   └─ Son Değiştirilme: {modified}")
                            break
    except Exception as e:
        print(f"   ⚠ pCloud dosya bilgisi alınamadı: {e}")
    
    # Veritabanına bağlan ve karar sayısını kontrol et
    try:
        conn = sqlite3.connect(str(local_db_path), check_same_thread=False)
        cursor = conn.cursor()
        
        # Karar sayısını al
        cursor.execute("SELECT COUNT(*) FROM decisions")
        count = cursor.fetchone()[0]
        
        # Toplam kayıt sayısını göster
        print(f"\n📊 1. Ceza Dairesi Veritabanı İstatistikleri:")
        print(f"   └─ Toplam Karar Sayısı: {count:,}")
        
        # Ek bilgiler (isteğe bağlı)
        cursor.execute("SELECT MIN(id), MAX(id) FROM decisions WHERE id IS NOT NULL AND id != ''")
        min_max = cursor.fetchone()
        if min_max and min_max[0]:
            print(f"   └─ En Eski Karar ID: {min_max[0]}")
            print(f"   └─ En Yeni Karar ID: {min_max[1]}")
        
        # URL sayısını da kontrol et
        cursor.execute("SELECT COUNT(DISTINCT url) FROM decisions")
        url_count = cursor.fetchone()[0]
        print(f"   └─ Benzersiz URL Sayısı: {url_count:,}")
        
        # Veritabanı şemasını kontrol et
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = [row[0] for row in cursor.fetchall()]
        print(f"   └─ Tablolar: {', '.join(tables)}")
        
        # Veritabanı bütünlük kontrolü
        cursor.execute("PRAGMA integrity_check")
        integrity_result = cursor.fetchone()
        if integrity_result:
            if integrity_result[0] == 'ok':
                print(f"   └─ Veritabanı Bütünlüğü: ✅ OK")
            else:
                print(f"   └─ Veritabanı Bütünlüğü: ⚠️  {integrity_result[0]}")
        
        conn.close()
        
        print(f"\n✅ Kontrol tamamlandı")
        
    except Exception as e:
        print(f"\n❌ Hata: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()

