"""
8. Ceza Dairesi veritabanını local'deki en güncel yedekle karşılaştır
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
    print("8. Ceza Dairesi - pCloud vs Local Yedek Karşılaştırması")
    print("=" * 70)
    
    scraper = YargitayScraperSQLite()
    
    # 8. Ceza Dairesi için pCloud path'i oluştur
    temp_decision_data = {
        'metadata': {
            'daire': '8. Ceza Dairesi'
        }
    }
    pcloud_path = scraper.get_pcloud_path(temp_decision_data)
    
    # Local temp path
    local_db_path = scraper.get_temp_db_path(pcloud_path)
    
    # Yedek klasörünü bul
    backup_dir = local_db_path.parent / "backups"
    print(f"\n📁 Yedek Klasörü: {backup_dir}")
    
    if not backup_dir.exists():
        print(f"❌ Yedek klasörü bulunamadı")
        return
    
    # Yedek dosyalarını bul
    backup_files = list(backup_dir.glob(f"{local_db_path.stem}_backup_*.db"))
    
    if not backup_files:
        print(f"❌ Yedek dosyası bulunamadı")
        return
    
    # En güncel yedeği bul (dosya adındaki timestamp'e göre veya modification time'a göre)
    latest_backup = None
    latest_time = 0
    
    for backup in backup_files:
        try:
            # Dosya adından timestamp çıkarmayı dene
            # Format: decisions_backup_TIMESTAMP.db
            parts = backup.stem.split('_backup_')
            if len(parts) > 1:
                try:
                    timestamp = int(parts[-1])
                    if timestamp > latest_time:
                        latest_time = timestamp
                        latest_backup = backup
                except:
                    # Timestamp yoksa modification time kullan
                    mtime = backup.stat().st_mtime
                    if mtime > latest_time:
                        latest_time = mtime
                        latest_backup = backup
            else:
                # Timestamp yoksa modification time kullan
                mtime = backup.stat().st_mtime
                if mtime > latest_time:
                    latest_time = mtime
                    latest_backup = backup
        except:
            continue
    
    if not latest_backup:
        print(f"❌ Geçerli yedek dosyası bulunamadı")
        return
    
    print(f"\n📋 Bulunan Yedek Dosyaları: {len(backup_files)}")
    print(f"   └─ En Güncel Yedek: {latest_backup.name}")
    print(f"   └─ Yedek Boyutu: {latest_backup.stat().st_size / (1024 * 1024):.2f} MB")
    
    # pCloud'dan güncel veritabanını indir
    print(f"\n🔄 pCloud'dan güncel veritabanı indiriliyor...")
    
    if scraper.pcloud_enabled:
        # Cache'i temizle ve pCloud'dan indir
        if pcloud_path in scraper.db_file_cache:
            del scraper.db_file_cache[pcloud_path]
        
        downloaded_path = scraper.pcloud_download_file(pcloud_path)
        if downloaded_path and downloaded_path.exists():
            pcloud_db_path = downloaded_path
        else:
            print(f"❌ Veritabanı pCloud'da bulunamadı veya indirilemedi")
            return
    else:
        print(f"❌ pCloud devre dışı")
        return
    
    print(f"✅ pCloud veritabanı indirildi")
    print(f"   └─ Dosya Boyutu: {pcloud_db_path.stat().st_size / (1024 * 1024):.2f} MB")
    
    # Her iki veritabanını da kontrol et
    print(f"\n📊 Karşılaştırma:")
    print("=" * 70)
    
    try:
        # pCloud veritabanı
        pcloud_conn = sqlite3.connect(str(pcloud_db_path), check_same_thread=False)
        pcloud_cursor = pcloud_conn.cursor()
        
        pcloud_cursor.execute("SELECT COUNT(*) FROM decisions")
        pcloud_count = pcloud_cursor.fetchone()[0]
        
        pcloud_cursor.execute("SELECT MIN(id), MAX(id) FROM decisions WHERE id IS NOT NULL AND id != ''")
        pcloud_min_max = pcloud_cursor.fetchone()
        pcloud_min_id = pcloud_min_max[0] if pcloud_min_max and pcloud_min_max[0] else None
        pcloud_max_id = pcloud_min_max[1] if pcloud_min_max and pcloud_min_max[1] else None
        
        pcloud_cursor.execute("SELECT COUNT(DISTINCT url) FROM decisions")
        pcloud_url_count = pcloud_cursor.fetchone()[0]
        
        # Bütünlük kontrolü
        pcloud_cursor.execute("PRAGMA integrity_check")
        pcloud_integrity = pcloud_cursor.fetchone()[0]
        
        pcloud_conn.close()
        
        # Yedek veritabanı
        backup_conn = sqlite3.connect(str(latest_backup), check_same_thread=False)
        backup_cursor = backup_conn.cursor()
        
        backup_cursor.execute("SELECT COUNT(*) FROM decisions")
        backup_count = backup_cursor.fetchone()[0]
        
        backup_cursor.execute("SELECT MIN(id), MAX(id) FROM decisions WHERE id IS NOT NULL AND id != ''")
        backup_min_max = backup_cursor.fetchone()
        backup_min_id = backup_min_max[0] if backup_min_max and backup_min_max[0] else None
        backup_max_id = backup_min_max[1] if backup_min_max and backup_min_max[1] else None
        
        backup_cursor.execute("SELECT COUNT(DISTINCT url) FROM decisions")
        backup_url_count = backup_cursor.fetchone()[0]
        
        # Bütünlük kontrolü
        backup_cursor.execute("PRAGMA integrity_check")
        backup_integrity = backup_cursor.fetchone()[0]
        
        backup_conn.close()
        
        # Karşılaştırma sonuçları
        print(f"\n📊 pCloud Veritabanı:")
        print(f"   └─ Toplam Karar: {pcloud_count:,}")
        print(f"   └─ Benzersiz URL: {pcloud_url_count:,}")
        print(f"   └─ En Eski ID: {pcloud_min_id}")
        print(f"   └─ En Yeni ID: {pcloud_max_id}")
        print(f"   └─ Bütünlük: {'✅ OK' if pcloud_integrity == 'ok' else '⚠️ ' + str(pcloud_integrity)}")
        
        print(f"\n📊 Local Yedek ({latest_backup.name}):")
        print(f"   └─ Toplam Karar: {backup_count:,}")
        print(f"   └─ Benzersiz URL: {backup_url_count:,}")
        print(f"   └─ En Eski ID: {backup_min_id}")
        print(f"   └─ En Yeni ID: {backup_max_id}")
        print(f"   └─ Bütünlük: {'✅ OK' if backup_integrity == 'ok' else '⚠️ ' + str(backup_integrity)}")
        
        print(f"\n🔍 Farklar:")
        print("=" * 70)
        
        count_diff = pcloud_count - backup_count
        url_diff = pcloud_url_count - backup_url_count
        
        if count_diff == 0:
            print(f"   ✅ Karar sayısı aynı: {pcloud_count:,}")
        elif count_diff > 0:
            print(f"   🔄 pCloud'da {count_diff:,} karar daha fazla")
        else:
            print(f"   ⚠️  Yedekte {abs(count_diff):,} karar daha fazla (pCloud'da eksik olabilir)")
        
        if url_diff == 0:
            print(f"   ✅ URL sayısı aynı: {pcloud_url_count:,}")
        elif url_diff > 0:
            print(f"   🔄 pCloud'da {url_diff:,} URL daha fazla")
        else:
            print(f"   ⚠️  Yedekte {abs(url_diff):,} URL daha fazla")
        
        if pcloud_max_id and backup_max_id:
            max_id_diff = int(pcloud_max_id) - int(backup_max_id)
            if max_id_diff == 0:
                print(f"   ✅ En yeni karar ID'si aynı: {pcloud_max_id}")
            elif max_id_diff > 0:
                print(f"   🔄 pCloud'da {max_id_diff:,} yeni karar var (ID: {backup_max_id} → {pcloud_max_id})")
            else:
                print(f"   ⚠️  Yedekte daha yeni karar var (ID: {backup_max_id} vs {pcloud_max_id})")
        
        # URL karşılaştırması (örnekleme)
        print(f"\n🔍 URL Karşılaştırması (ilk 10):")
        backup_conn = sqlite3.connect(str(latest_backup), check_same_thread=False)
        backup_cursor = backup_conn.cursor()
        backup_cursor.execute("SELECT url FROM decisions ORDER BY id DESC LIMIT 10")
        backup_urls = set(row[0] for row in backup_cursor.fetchall())
        backup_conn.close()
        
        pcloud_conn = sqlite3.connect(str(pcloud_db_path), check_same_thread=False)
        pcloud_cursor = pcloud_conn.cursor()
        pcloud_cursor.execute("SELECT url FROM decisions ORDER BY id DESC LIMIT 10")
        pcloud_urls = set(row[0] for row in pcloud_cursor.fetchall())
        pcloud_conn.close()
        
        only_in_pcloud = pcloud_urls - backup_urls
        only_in_backup = backup_urls - pcloud_urls
        
        if only_in_pcloud:
            print(f"   🔄 pCloud'da olup yedekte olmayan (son 10'dan): {len(only_in_pcloud)}")
        if only_in_backup:
            print(f"   ⚠️  Yedekte olup pCloud'da olmayan (son 10'dan): {len(only_in_backup)}")
        if not only_in_pcloud and not only_in_backup:
            print(f"   ✅ Son 10 URL aynı")
        
        print(f"\n✅ Karşılaştırma tamamlandı")
        
    except Exception as e:
        print(f"\n❌ Hata: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()

