"""Veritabanındaki içerik formatını kontrol et"""
import sqlite3
import tempfile
from pathlib import Path
import json
import base64

temp_dir = tempfile.gettempdir()
db_path = Path(temp_dir) / 'adalet_pcloud' / 'EVG_data' / 'adalet' / 'Yargıtay' / '3. Hukuk Dairesi' / 'decisions.db'

if not db_path.exists():
    print(f"❌ Veritabanı bulunamadı: {db_path}")
    exit(1)

conn = sqlite3.connect(str(db_path))
cursor = conn.cursor()
cursor.execute('SELECT content FROM decisions ORDER BY id DESC LIMIT 3')
rows = cursor.fetchall()
conn.close()

print("=" * 70)
print("İÇERİK FORMATI KONTROLÜ")
print("=" * 70)
print()

for i, row in enumerate(rows, 1):
    content = row[0] if row else ''
    print(f"Karar {i}:")
    print(f"  Tip: {type(content)}")
    print(f"  Uzunluk: {len(content) if content else 0}")
    print(f"  İlk 200 karakter: {repr(content[:200])}")
    
    # Base64 kontrolü
    if isinstance(content, str):
        # Base64 karakterleri kontrol et
        base64_chars = set('ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/=')
        content_chars = set(content[:100])
        is_base64_like = len(content_chars - base64_chars) < len(content_chars) * 0.1
        
        print(f"  Base64 gibi görünüyor: {is_base64_like}")
        
        if is_base64_like and content.startswith('PGh0bWw'):
            try:
                decoded = base64.b64decode(content).decode('utf-8')
                print(f"  ✅ Base64 decode başarılı!")
                print(f"  Decode edilmiş ilk 100 karakter: {decoded[:100]}")
            except Exception as e:
                print(f"  ✗ Base64 decode hatası: {e}")
        
        # JSON kontrolü
        try:
            parsed = json.loads(content)
            print(f"  ⚠ JSON formatında! Type: {type(parsed)}")
            if isinstance(parsed, dict):
                print(f"  Keys: {list(parsed.keys())}")
                if 'content' in parsed:
                    inner_content = parsed['content']
                    print(f"  İç content tipi: {type(inner_content)}")
                    print(f"  İç content ilk 100: {repr(str(inner_content)[:100])}")
        except:
            pass
    
    print()

