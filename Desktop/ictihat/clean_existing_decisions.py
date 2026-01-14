"""
Mevcut veritabanındaki kararları temizleyen script
- Tüm veritabanı dosyalarını tarar
- Her kararın içeriğini temizler
- Temizlenmiş içeriği veritabanına geri yazar
"""
import sqlite3
import json
import re
from pathlib import Path
from typing import Dict

# Yollar
db_base_path = Path(r"P:\EVG_data\istinaf")

def clean_decision_content(content: str) -> str:
    """Karar içeriğinden gereksiz metadata bilgilerini temizle (istinaf.py'deki aynı fonksiyon)"""
    if not content:
        return content
    
    # 1. T.C. ile başlayan ve mahkeme bilgilerini içeren kısmı kaldır
    content = re.sub(
        r'T\.C\..*?BÖLGE\s*ADLİYE\s*MAHKEMESİ.*?KARAR\s*NO\s*:.*?',
        '',
        content,
        flags=re.IGNORECASE | re.DOTALL
    )
    
    content = re.sub(
        r'T\.C\..*?BÖLGE\s*ADLİYE\s*MAHKEMESİ.*?ESAS\s*NO.*?KARAR\s*NO.*?',
        '',
        content,
        flags=re.IGNORECASE | re.DOTALL
    )
    
    content = re.sub(
        r'T\.C\..*?HUKUK\s*DAİRESİ.*?(?:ESAS\s*NO|KARAR\s*NO).*?',
        '',
        content,
        flags=re.IGNORECASE | re.DOTALL
    )
    
    # 2. "T Ü R K M İ L L E T İ A D I N A K A R A R" gibi boşluklu başlıkları kaldır
    content = re.sub(
        r'T\s*Ü\s*R\s*K\s*M\s*İ\s*L\s*L\s*E\s*T\s*İ\s*A\s*D\s*I\s*N\s*A\s*K\s*A\s*R\s*A\s*R.*?',
        '',
        content,
        flags=re.IGNORECASE | re.DOTALL
    )
    
    content = re.sub(
        r'TÜRKMİLLETİADINAKARAR.*?',
        '',
        content,
        flags=re.IGNORECASE | re.DOTALL
    )
    
    # 3. "İNCELENEN KARARINMAHKEMESİ" ve "ARA KA" içeren kısımları kaldır
    content = re.sub(
        r'İNCELENEN\s*KARARINMAHKEMESİ.*?ARA\s*KA.*?',
        '',
        content,
        flags=re.IGNORECASE | re.DOTALL
    )
    
    content = re.sub(
        r'İNCELENEN\s*KARARINMAHKEMESİ.*?',
        '',
        content,
        flags=re.IGNORECASE | re.DOTALL
    )
    
    content = re.sub(
        r'ARA\s*KA.*?',
        '',
        content,
        flags=re.IGNORECASE | re.DOTALL
    )
    
    # İçeriğin başından "Id:" kısmına kadar olan kısmı kaldır (EN ÖNCE BU)
    # "Id:" satırı da metadata'dan geliyor, o yüzden onu da kaldırıp sonrasını al
    if 'Id:' in content or 'ID:' in content.upper():
        # "Id:" satırını da kaldır, sadece sonrasını al
        match = re.search(r'Id\s*:\s*[^\n]*(?:\n|$)(.*)', content, re.IGNORECASE | re.DOTALL)
        if match and match.group(1).strip():
            content = match.group(1).strip()
        else:
            # Eğer yeni satır yoksa, "Id:" sonrasındaki tüm karakterleri al
            match = re.search(r'Id\s*:\s*(.+)', content, re.IGNORECASE | re.DOTALL)
            if match and match.group(1).strip():
                content = match.group(1).strip()
    
    # 4. URL ve metadata bilgilerini kaldır
    content = re.sub(
        r'URL\s*:\s*https?://emsal\.uyap\.gov\.tr[^\n]*',
        '',
        content,
        flags=re.IGNORECASE
    )
    
    # 5. Fmty, Fmc, Fmte, Fmu, Ptid, Tid, Sid, Id gibi metadata satırlarını kaldır
    metadata_patterns = [
        r'Fmty\s*:\s*[^\n]*',
        r'Fmc\s*:\s*[^\n]*',
        r'Fmte\s*:\s*[^\n]*',
        r'Fmu\s*:\s*[^\n]*',
        r'Ptid\s*:\s*[^\n]*',
        r'Tid\s*:\s*[^\n]*',
        r'Sid\s*:\s*[^\n]*',
        r'Id\s*:\s*[^\n]*',  # Id: satırını da kaldır
        r'İşlem başarıyla gerçekleştirildi[^\n]*',
        r'ADALET_SUCCESS[^\n]*',
        r'^SUCCESS$',
        r'^None$',
    ]
    
    for pattern in metadata_patterns:
        content = re.sub(pattern, '', content, flags=re.IGNORECASE | re.MULTILINE)
    
    # Şimdi satır satır işle
    lines = content.split('\n')
    cleaned_lines = []
    skip_next_empty = False
    
    for line in lines:
        line_stripped = line.strip()
        
        if not line_stripped:
            if not skip_next_empty:
                cleaned_lines.append('')
                skip_next_empty = True
            continue
        
        skip_next_empty = False
        should_skip = False
        
        if re.search(r'^T\.C\.', line_stripped, re.IGNORECASE):
            if re.search(r'BÖLGE\s*ADLİYE\s*MAHKEMESİ', line_stripped, re.IGNORECASE):
                if re.search(r'ESAS\s*NO|KARAR\s*NO', line_stripped, re.IGNORECASE):
                    should_skip = True
            elif len(line_stripped) < 500 and re.search(r'ESAS\s*NO|KARAR\s*NO|HUKUK\s*DAİRESİ', line_stripped, re.IGNORECASE):
                should_skip = True
        
        if re.search(r'T\s*Ü\s*R\s*K\s*M\s*İ\s*L\s*L\s*E\s*T\s*İ\s*A\s*D\s*I\s*N\s*A\s*K\s*A\s*R\s*A\s*R', line_stripped, re.IGNORECASE):
            should_skip = True
        if 'TÜRKMİLLETİADINAKARAR' in line_stripped.upper().replace(' ', ''):
            should_skip = True
        
        if 'İNCELENEN KARARINMAHKEMESİ' in line_stripped or 'İNCELENENKARARINMAHKEMESİ' in line_stripped.upper().replace(' ', ''):
            should_skip = True
        if 'ARA KA' in line_stripped or 'ARAKA' in line_stripped.upper().replace(' ', ''):
            should_skip = True
        
        if re.search(r'^(URL|Fmty|Fmc|Fmte|Fmu|Ptid|Tid|Sid|Id)\s*:', line_stripped, re.IGNORECASE):
            should_skip = True
        
        if re.search(r'https?://emsal\.uyap\.gov\.tr', line_stripped, re.IGNORECASE):
            should_skip = True
        
        if should_skip:
            continue
        
        cleaned_lines.append(line)
    
    cleaned_content = '\n'.join(cleaned_lines)
    cleaned_content = re.sub(r'\n{4,}', '\n\n\n', cleaned_content)
    cleaned_content = cleaned_content.strip()
    
    return cleaned_content

def main():
    print("=" * 70)
    print("MEVCUT VERİTABANINDAKİ KARARLARI TEMİZLEME SCRIPTİ")
    print("=" * 70)
    print()
    
    # Tüm veritabanı dosyalarını bul
    db_files = list(db_base_path.glob("**/decisions.db"))
    
    if not db_files:
        print(f"❌ Veritabanı dosyası bulunamadı: {db_base_path}")
        return
    
    print(f"📂 {len(db_files)} veritabanı dosyası bulundu\n")
    
    total_cleaned = 0
    total_processed = 0
    
    for db_path in db_files:
        try:
            relative_path = db_path.relative_to(db_base_path)
            print(f"📂 İşleniyor: {relative_path}")
            
            conn = sqlite3.connect(str(db_path), check_same_thread=False)
            cursor = conn.cursor()
            
            # Tüm kararları al
            cursor.execute("SELECT id, url, content FROM decisions")
            rows = cursor.fetchall()
            
            if not rows:
                print(f"   ⏭️  Karar yok, atlanıyor\n")
                conn.close()
                continue
            
            print(f"   📄 {len(rows)} karar bulundu")
            
            cleaned_count = 0
            
            for row in rows:
                decision_id, url, content = row
                
                if not content:
                    continue
                
                # İçeriği temizle
                cleaned_content = clean_decision_content(content)
                
                # Eğer içerik değiştiyse güncelle
                if cleaned_content != content:
                    cursor.execute(
                        "UPDATE decisions SET content = ? WHERE id = ?",
                        (cleaned_content, decision_id)
                    )
                    cleaned_count += 1
                    total_cleaned += 1
                
                total_processed += 1
            
            conn.commit()
            conn.close()
            
            if cleaned_count > 0:
                print(f"   ✓ {cleaned_count} karar temizlendi\n")
            else:
                print(f"   ⏭️  Temizlenecek karar yok\n")
            
        except Exception as e:
            print(f"   ✗ Hata: {e}\n")
            import traceback
            traceback.print_exc()
            continue
    
    print("=" * 70)
    print(f"✅ İşlem tamamlandı!")
    print(f"📄 Toplam işlenen: {total_processed}")
    print(f"🧹 Toplam temizlenen: {total_cleaned}")
    print("=" * 70)

if __name__ == "__main__":
    main()

