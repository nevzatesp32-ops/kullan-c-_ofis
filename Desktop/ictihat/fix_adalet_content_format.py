"""
Adalet veritabanındaki eski kararların içerik formatını düzelt (pCloud'tan indirip düzelttikten sonra geri yükler)
- Eski format: "{'content': 'base64...', 'mimeType': '...', 'version': 1}" (Python dict string)
- Yeni format: Decode edilmiş HTML içeriği
"""
import sqlite3
import tempfile
from pathlib import Path
import json
import base64
import ast
from bs4 import BeautifulSoup
import sys
import os

# adalet.py'den pCloud fonksiyonlarını kullanmak için import et
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# adalet.py'yi import et (sadece pCloud fonksiyonları için)
try:
    from adalet import YargitayScraperSQLite
except ImportError:
    print("❌ adalet.py bulunamadı!")
    sys.exit(1)

temp_dir = tempfile.gettempdir()
db_base_path = Path(temp_dir) / "adalet_pcloud"

def fix_content(content_str: str) -> str:
    """Eski format içeriği düzelt"""
    if not content_str or not isinstance(content_str, str):
        return content_str
    
    # Python dict string formatını kontrol et
    if content_str.strip().startswith("{'content':") or content_str.strip().startswith('{"content":'):
        try:
            # Python dict string'ini parse et
            content_dict = ast.literal_eval(content_str)
            if isinstance(content_dict, dict) and 'content' in content_dict:
                encoded_content = content_dict['content']
                
                # Base64 decode
                try:
                    decoded_html = base64.b64decode(encoded_content).decode('utf-8')
                    
                    # HTML'den text çıkar
                    soup = BeautifulSoup(decoded_html, 'html.parser')
                    body = soup.find('body')
                    if body:
                        text_content = body.get_text(separator='\n', strip=True)
                        if text_content and len(text_content.strip()) > 100:
                            return text_content
                    
                    # Body yoksa HTML'i direkt kullan
                    return decoded_html
                except Exception as decode_error:
                    print(f"    ⚠ Base64 decode hatası: {decode_error}")
                    return content_str
        except Exception as parse_error:
            print(f"    ⚠ Parse hatası: {parse_error}")
            return content_str
    
    # Zaten doğru formatta
    return content_str

def fix_database(db_path: Path) -> tuple:
    """Bir veritabanındaki tüm kararları düzelt"""
    fixed_count = 0
    total_count = 0
    
    try:
        conn = sqlite3.connect(str(db_path))
        cursor = conn.cursor()
        
        # Tüm kararları al
        cursor.execute("SELECT id, content FROM decisions")
        rows = cursor.fetchall()
        total_count = len(rows)
        
        for row_id, old_content in rows:
            new_content = fix_content(old_content)
            
            # Eğer içerik değiştiyse güncelle
            if new_content != old_content:
                cursor.execute("UPDATE decisions SET content = ? WHERE id = ?", (new_content, row_id))
                fixed_count += 1
        
        conn.commit()
        conn.close()
        
        return fixed_count, total_count
        
    except Exception as e:
        print(f"  ✗ Veritabanı işlenirken hata: {e}")
        import traceback
        traceback.print_exc()
        return 0, 0

def main():
    print("=" * 70)
    print("ADALET VERİTABANI İÇERİK FORMATI DÜZELTME")
    print("=" * 70)
    print()
    
    # Tüm veritabanı dosyalarını bul
    db_files = list(db_base_path.glob("**/decisions.db"))
    
    if not db_files:
        print(f"❌ Veritabanı dosyası bulunamadı: {db_base_path}")
        return
    
    print(f"📂 {len(db_files)} veritabanı dosyası bulundu\n")
    
    total_fixed = 0
    total_processed = 0
    
    for db_path in db_files:
        relative_path = db_path.relative_to(db_base_path)
        print(f"📂 İşleniyor: {relative_path}")
        
        fixed, total = fix_database(db_path)
        total_fixed += fixed
        total_processed += total
        
        if fixed > 0:
            print(f"  ✅ {fixed}/{total} karar düzeltildi")
        else:
            print(f"  ℹ️  {total} karar kontrol edildi, düzeltme gerekmedi")
        print()
    
    print("=" * 70)
    print(f"✅ İşlem tamamlandı!")
    print(f"📄 Toplam {total_processed} karar kontrol edildi")
    print(f"🔧 {total_fixed} karar düzeltildi")
    print("=" * 70)

if __name__ == "__main__":
    main()

