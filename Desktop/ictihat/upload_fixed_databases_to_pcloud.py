"""
Local'de düzeltilmiş veritabanlarını pCloud'a yükle
"""
import sys
import os
from pathlib import Path
import tempfile

# adalet.py'yi import et
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from adalet import YargitayScraperSQLite
import threading

temp_dir = tempfile.gettempdir()
db_base_path = Path(temp_dir) / "adalet_pcloud"

def get_pcloud_path_from_local_path(local_path: Path) -> str:
    """Local path'ten pCloud path'i oluştur"""
    # Local: C:\Users\...\Temp\adalet_pcloud\EVG_data\adalet\Yargıtay\1. Hukuk Dairesi\decisions.db
    # pCloud: EVG_data/adalet/Yargıtay/1. Hukuk Dairesi/decisions.db
    
    # adalet_pcloud'dan sonrasını al
    try:
        relative_path = local_path.relative_to(db_base_path)
        # Windows path'i Unix path'e çevir
        pcloud_path = str(relative_path).replace('\\', '/')
        return pcloud_path
    except ValueError:
        # Eğer relative path bulunamazsa, direkt path'i kullan
        parts = local_path.parts
        if 'adalet_pcloud' in parts:
            idx = parts.index('adalet_pcloud')
            pcloud_parts = parts[idx+1:]
            return '/'.join(pcloud_parts)
        return None

def main():
    print("=" * 70)
    print("DÜZELTİLMİŞ VERİTABANLARINI PCLOUD'A YÜKLEME")
    print("=" * 70)
    print()
    
    # Scraper oluştur (pCloud bağlantısı için)
    print_lock = threading.Lock()
    scraper = YargitayScraperSQLite()
    
    # pCloud bağlantısını kontrol et
    if not scraper.pcloud_enabled:
        print("❌ pCloud devre dışı!")
        return
    
    print("📡 pCloud'a bağlanılıyor...")
    if not scraper.pcloud_login():
        print("❌ pCloud girişi başarısız!")
        return
    
    print("✅ pCloud bağlantısı başarılı!\n")
    
    # Tüm veritabanı dosyalarını bul
    db_files = list(db_base_path.glob("**/decisions.db"))
    
    if not db_files:
        print(f"❌ Veritabanı dosyası bulunamadı: {db_base_path}")
        return
    
    print(f"📂 {len(db_files)} veritabanı dosyası bulundu\n")
    
    total_uploaded = 0
    total_failed = 0
    
    for db_path in db_files:
        relative_path = db_path.relative_to(db_base_path)
        pcloud_path = get_pcloud_path_from_local_path(db_path)
        
        if not pcloud_path:
            print(f"⚠️  pCloud path oluşturulamadı: {relative_path}")
            continue
        
        print(f"📤 Yükleniyor: {relative_path}")
        print(f"   pCloud path: {pcloud_path}")
        
        # pCloud'a yükle
        success = scraper.pcloud_upload_file(db_path, pcloud_path)
        
        if success:
            print(f"   ✅ Başarıyla yüklendi")
            total_uploaded += 1
        else:
            print(f"   ✗ Yükleme başarısız")
            total_failed += 1
        print()
    
    print("=" * 70)
    print(f"✅ İşlem tamamlandı!")
    print(f"📤 Başarıyla yüklenen: {total_uploaded}/{len(db_files)}")
    if total_failed > 0:
        print(f"✗ Başarısız: {total_failed}")
    print("=" * 70)

if __name__ == "__main__":
    main()

