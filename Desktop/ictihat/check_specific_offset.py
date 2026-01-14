"""
Belirli offset'teki bozuk kısımları kontrol et
"""
from pathlib import Path

def main():
    downloads_path = Path.home() / "Downloads"
    db_path = downloads_path / "decisions (1).db"
    
    if not db_path.exists():
        print(f"❌ Dosya bulunamadı: {db_path}")
        return
    
    file_size = db_path.stat().st_size
    print(f"📁 Dosya: {db_path}")
    print(f"📊 Boyut: {file_size:,} byte ({file_size/1024/1024:.2f} MB)\n")
    
    # 18637. satır yaklaşık offset'i hesapla (satır başına ortalama 80 byte varsayarak)
    estimated_offset = 18637 * 80
    print(f"📍 18637. satır yaklaşık offset: {estimated_offset:,} byte ({estimated_offset/1024/1024:.2f} MB)")
    print(f"   Bu offset dosya boyutunun %{estimated_offset / file_size * 100:.1f}'i\n")
    
    # Bu offset civarındaki veriyi kontrol et
    check_offset = min(estimated_offset, file_size - 1000)
    
    print(f"🔍 Offset {check_offset:,} civarındaki veri kontrol ediliyor...\n")
    
    with open(db_path, 'rb') as f:
        # Offset'ten önce ve sonra oku
        start_offset = max(0, check_offset - 500)
        f.seek(start_offset)
        data = f.read(1000)
        
        print(f"📝 Offset {start_offset:,} - {start_offset + len(data):,} arası:")
        print(f"   İlk 200 byte (hex): {data[:200].hex()}")
        print(f"\n   İlk 200 byte (text, hatalar yok sayılarak):")
        try:
            text = data[:200].decode('utf-8', errors='ignore')
            print(f"   {text[:100]}")
        except:
            print("   (Decode edilemedi)")
        
        # Bozuk byte'ları bul
        print(f"\n   Bozuk byte kontrolü:")
        null_count = sum(1 for b in data if b == 0)
        print(f"   - Null byte sayısı: {null_count}/{len(data)}")
        
        # Geçersiz UTF-8 sekansları bul
        invalid_utf8 = []
        i = 0
        while i < len(data):
            try:
                if data[i] < 0x80:
                    i += 1
                elif (data[i] & 0xE0) == 0xC0:
                    if i + 1 >= len(data) or (data[i+1] & 0xC0) != 0x80:
                        invalid_utf8.append(i)
                    i += 2
                elif (data[i] & 0xF0) == 0xE0:
                    if i + 2 >= len(data) or (data[i+1] & 0xC0) != 0x80 or (data[i+2] & 0xC0) != 0x80:
                        invalid_utf8.append(i)
                    i += 3
                elif (data[i] & 0xF8) == 0xF0:
                    if i + 3 >= len(data) or any((data[i+j] & 0xC0) != 0x80 for j in range(1, 4)):
                        invalid_utf8.append(i)
                    i += 4
                else:
                    invalid_utf8.append(i)
                    i += 1
            except:
                invalid_utf8.append(i)
                i += 1
        
        if invalid_utf8:
            print(f"   - Geçersiz UTF-8 sekansları: {len(invalid_utf8)} adet")
            print(f"     İlk 10 geçersiz offset: {invalid_utf8[:10]}")
        else:
            print(f"   - Geçersiz UTF-8 sekansı bulunamadı")

if __name__ == "__main__":
    main()





