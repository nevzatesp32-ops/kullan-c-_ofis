"""
Bozuk SQLite veritabanı dosyasında bozuk kısımları bul
"""
from pathlib import Path
import sqlite3
import struct

def check_sqlite_page(db_path: Path, page_num: int, page_size: int = 4096):
    """Belirli bir sayfanın bozuk olup olmadığını kontrol et"""
    try:
        offset = page_num * page_size
        
        with open(db_path, 'rb') as f:
            f.seek(offset)
            page_data = f.read(page_size)
            
            if len(page_data) < page_size:
                return False, "Sayfa eksik"
            
            # Sayfa 0 header sayfasıdır, özel kontrol
            if page_num == 0:
                # SQLite header kontrolü
                header = page_data[:16]
                if header[:16] != b'SQLite format 3\x00':
                    return False, "Geçersiz SQLite header"
                return True, "OK"
            
            # Diğer sayfalar için sayfa tipini kontrol et
            # Sayfa tipi genelde sayfanın belirli bir offset'inde bulunur
            # Ama bu karmaşık, sadece sayfanın okunabilir olup olmadığını kontrol edelim
            
            # Sayfanın tamamen null byte'larla dolu olup olmadığını kontrol et
            if all(b == 0 for b in page_data):
                return False, "Sayfa tamamen boş"
            
            return True, "OK"
    except Exception as e:
        return False, str(e)

def find_corrupted_sections(db_path: Path):
    """Bozuk kısımları bul"""
    print("=" * 60)
    print("BOZUK KISIMLARI BULMA")
    print("=" * 60)
    print(f"\n📁 Dosya: {db_path}")
    print(f"📊 Boyut: {db_path.stat().st_size / 1024 / 1024:.2f} MB\n")
    
    file_size = db_path.stat().st_size
    page_size = 4096
    total_pages = file_size // page_size
    
    print(f"📄 Toplam sayfa sayısı: {total_pages}")
    print(f"🔍 Kontrol ediliyor...\n")
    
    corrupted_pages = []
    corrupted_ranges = []
    
    # SQLite sayfa boyutunu header'dan oku
    try:
        with open(db_path, 'rb') as f:
            header = f.read(100)
            if len(header) >= 16 and header[:16] == b'SQLite format 3\x00':
                # Sayfa boyutu 16-17. byte'larda (big-endian)
                page_size = struct.unpack('>H', header[16:18])[0]
                if page_size == 1:
                    # 1 değeri 65536 anlamına gelir
                    page_size = 65536
                print(f"📏 SQLite sayfa boyutu: {page_size} byte\n")
                total_pages = file_size // page_size
                print(f"📄 Toplam sayfa sayısı (güncellenmiş): {total_pages}\n")
    except:
        page_size = 4096
        print(f"⚠ Sayfa boyutu okunamadı, varsayılan: {page_size} byte\n")
    
    # Her sayfayı kontrol et (sayfa 0'ı atla, o header)
    for page_num in range(1, total_pages):
        is_ok, msg = check_sqlite_page(db_path, page_num, page_size)
        
        if not is_ok:
            corrupted_pages.append((page_num, msg))
            
            # Bozuk sayfa aralıklarını birleştir
            if not corrupted_ranges or page_num != corrupted_ranges[-1][1] + 1:
                corrupted_ranges.append([page_num, page_num])
            else:
                corrupted_ranges[-1][1] = page_num
        
        if (page_num + 1) % 100 == 0:
            print(f"   Kontrol edildi: {page_num + 1}/{total_pages} sayfa...", end='\r')
    
    print(f"\n✅ Kontrol tamamlandı\n")
    
    # Sonuçları göster
    if corrupted_pages:
        print(f"❌ Bozuk sayfa sayısı: {len(corrupted_pages)}")
        print(f"\n📋 Bozuk sayfa aralıkları:")
        
        for start, end in corrupted_ranges:
            start_offset = start * page_size
            end_offset = (end + 1) * page_size
            start_mb = start_offset / 1024 / 1024
            end_mb = end_offset / 1024 / 1024
            
            if start == end:
                print(f"   Sayfa {start} (offset: {start_offset:,} - {start_mb:.2f} MB)")
            else:
                print(f"   Sayfa {start}-{end} (offset: {start_offset:,}-{end_offset:,} - {start_mb:.2f}-{end_mb:.2f} MB)")
        
        # İlk 10 bozuk sayfanın detaylarını göster
        print(f"\n📝 İlk 10 bozuk sayfa detayları:")
        for i, (page_num, msg) in enumerate(corrupted_pages[:10], 1):
            offset = page_num * page_size
            print(f"   {i}. Sayfa {page_num} (offset: {offset:,}) - {msg}")
    else:
        print("✅ Tüm sayfalar sağlam görünüyor (sayfa yapısı açısından)")
    
    # SQLite bağlantısı ile kontrol et
    print(f"\n🔍 SQLite ile detaylı kontrol...")
    try:
        conn = sqlite3.connect(str(db_path), timeout=5.0)
        cursor = conn.cursor()
        
        # Quick check
        cursor.execute("PRAGMA quick_check;")
        result = cursor.fetchone()
        print(f"   Quick check: {result[0] if result else 'HATA'}")
        
        # Integrity check (daha yavaş ama detaylı)
        print(f"   Integrity check yapılıyor (bu biraz zaman alabilir)...")
        cursor.execute("PRAGMA integrity_check;")
        integrity_result = cursor.fetchone()
        
        if integrity_result:
            if integrity_result[0] == 'ok':
                print(f"   ✅ Integrity check: OK")
            else:
                print(f"   ❌ Integrity check: {integrity_result[0][:200]}...")
        
        conn.close()
    except Exception as e:
        print(f"   ❌ SQLite kontrol hatası: {e}")
    
    return corrupted_pages, corrupted_ranges

def main():
    downloads_path = Path.home() / "Downloads"
    db_file = downloads_path / "decisions (1).db"
    
    if not db_file.exists():
        print(f"❌ Dosya bulunamadı: {db_file}")
        return
    
    corrupted_pages, corrupted_ranges = find_corrupted_sections(db_file)
    
    # Sonuçları dosyaya kaydet
    if corrupted_pages:
        report_file = db_file.parent / "corrupted_sections_report.txt"
        with open(report_file, 'w', encoding='utf-8') as f:
            f.write("BOZUK KISIMLAR RAPORU\n")
            f.write("=" * 60 + "\n\n")
            f.write(f"Toplam bozuk sayfa: {len(corrupted_pages)}\n\n")
            f.write("Bozuk sayfa aralıkları:\n")
            for start, end in corrupted_ranges:
                start_offset = start * 4096
                end_offset = (end + 1) * 4096
                if start == end:
                    f.write(f"  Sayfa {start} (offset: {start_offset:,})\n")
                else:
                    f.write(f"  Sayfa {start}-{end} (offset: {start_offset:,}-{end_offset:,})\n")
        
        print(f"\n💾 Rapor kaydedildi: {report_file}")

if __name__ == "__main__":
    main()

