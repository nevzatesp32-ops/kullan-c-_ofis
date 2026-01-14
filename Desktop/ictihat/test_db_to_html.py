"""
Veritabanından kararları okuyup HTML'e çeviren test scripti
- Tüm veritabanı dosyalarını tarar
- Kararları HTML'e çevirir
- Klasör yapısını korur
"""
import sqlite3
import json
import re
from pathlib import Path
from typing import Dict, Optional

import tempfile

# Yollar - Yargıtay için temp dizindeki pCloud veritabanları
temp_dir = tempfile.gettempdir()
db_base_path = Path(temp_dir) / "yargitay_pcloud"
html_output_path = Path(temp_dir) / "yargitay_html"

def decision_to_html(decision_data: Dict, output_path: Path) -> Optional[Path]:
    """Kararı HTML'e çevir ve kaydet"""
    try:
        title = decision_data.get('title', 'Karar')
        url = decision_data.get('url', '#')
        content = decision_data.get('content', 'İçerik bulunamadı')
        metadata = decision_data.get('metadata', {})
        legislation = decision_data.get('legislation', [])
        
        html_content = f"""<!DOCTYPE html>
<html lang="tr">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{title}</title>
    <style>
        * {{
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }}
        body {{
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            line-height: 1.6;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            padding: 20px;
        }}
        .container {{
            max-width: 1200px;
            margin: 0 auto;
            background-color: white;
            padding: 40px;
            border-radius: 12px;
            box-shadow: 0 10px 40px rgba(0,0,0,0.2);
        }}
        h1 {{
            color: #2c3e50;
            border-bottom: 4px solid #667eea;
            padding-bottom: 15px;
            margin-bottom: 30px;
            font-size: 28px;
        }}
        .metadata {{
            background: linear-gradient(135deg, #f5f7fa 0%, #c3cfe2 100%);
            padding: 20px;
            border-radius: 8px;
            margin-bottom: 30px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.1);
        }}
        .metadata-item {{
            margin: 10px 0;
            display: flex;
            align-items: flex-start;
        }}
        .metadata-label {{
            font-weight: bold;
            color: #34495e;
            min-width: 120px;
            margin-right: 10px;
        }}
        .metadata-value {{
            color: #555;
            flex: 1;
        }}
        .url {{
            word-break: break-all;
            color: #667eea;
            text-decoration: none;
            transition: color 0.3s;
        }}
        .url:hover {{
            color: #764ba2;
            text-decoration: underline;
        }}
        .content {{
            white-space: pre-wrap;
            font-size: 15px;
            line-height: 2;
            color: #2c3e50;
            background-color: #fafbfc;
            padding: 30px;
            border-radius: 8px;
            border-left: 5px solid #667eea;
            box-shadow: 0 2px 8px rgba(0,0,0,0.05);
            font-family: 'Georgia', 'Times New Roman', serif;
        }}
        .info {{
            margin-top: 30px;
            padding: 15px;
            background-color: #e8f4f8;
            border-radius: 8px;
            font-size: 12px;
            color: #555;
            border-left: 4px solid #3498db;
        }}
    </style>
</head>
<body>
    <div class="container">
        <h1>{title}</h1>
        
        <div class="metadata">
            <div class="metadata-item">
                <span class="metadata-label">URL:</span>
                <span class="metadata-value">
                    <a href="https://karararama.yargitay.gov.tr/{url}" target="_blank" class="url">{url}</a>
                </span>
            </div>
"""
        
        for key, value in metadata.items():
            label = key.replace('_', ' ').title()
            html_content += f"""
            <div class="metadata-item">
                <span class="metadata-label">{label}:</span>
                <span class="metadata-value">{value}</span>
            </div>
"""
        
        html_content += f"""
        </div>
        
        <div class="content">{content}</div>
        
        <div class="info">
            <strong>📄 Kaynak:</strong> SQLite Veritabanı<br>
            <strong>💾 Format:</strong> SQLite → HTML (Test amaçlı)
        </div>
    </div>
</body>
</html>
"""
        
        # HTML dosyasını kaydet
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(html_content)
        
        return output_path
        
    except Exception as e:
        print(f"  ✗ HTML oluşturma hatası: {e}")
        import traceback
        traceback.print_exc()
        return None

def get_html_filename_from_url(url: str) -> str:
    """URL'den HTML dosya adı oluştur"""
    if not url:
        return "unknown.html"
    
    # URL'den dosya adını çıkar
    url_parts = url.rstrip('/').split('/')
    if url_parts:
        file_name = url_parts[-1]
        # Özel karakterleri temizle
        file_name = re.sub(r'[<>:"/\\|?*]', '_', file_name)
        return f"{file_name}.html"
    return "unknown.html"

def main():
    print("=" * 70)
    print("VERİTABANI → HTML TEST SCRIPTİ (SON 10 KARAR)")
    print("=" * 70)
    print()
    
    # Çıktı klasörünü oluştur
    html_output_path.mkdir(parents=True, exist_ok=True)
    
    # Tüm veritabanı dosyalarını bul
    db_files = list(db_base_path.glob("**/decisions.db"))
    
    if not db_files:
        print(f"❌ Veritabanı dosyası bulunamadı: {db_base_path}")
        return
    
    print(f"📂 {len(db_files)} veritabanı dosyası bulundu\n")
    
    # Tüm kararları topla (id, db_path, row bilgileri ile)
    all_decisions = []
    
    for db_path in db_files:
        try:
            # Klasör yapısını koru (db_path'a göre)
            relative_path = db_path.relative_to(db_base_path)
            folder_structure = relative_path.parent
            
            print(f"📂 Taranıyor: {relative_path}")
            
            conn = sqlite3.connect(str(db_path), check_same_thread=False)
            cursor = conn.cursor()
            
            # Tüm kararları id ile birlikte al
            cursor.execute("SELECT id, title, url, content, metadata_json, legislation_json FROM decisions ORDER BY id DESC")
            rows = cursor.fetchall()
            conn.close()
            
            print(f"   📄 {len(rows)} karar bulundu")
            
            for row in rows:
                all_decisions.append({
                    'id': row[0],
                    'title': row[1],
                    'url': row[2],
                    'content': row[3],
                    'metadata': json.loads(row[4]) if row[4] else {},
                    'legislation': json.loads(row[5]) if row[5] else [],
                    'db_path': db_path,
                    'folder_structure': folder_structure
                })
            
        except Exception as e:
            print(f"   ✗ Veritabanı işlenirken hata: {e}\n")
            continue
    
    # ID'ye göre sırala ve son 10 kararı al
    all_decisions.sort(key=lambda x: x['id'], reverse=True)
    last_10_decisions = all_decisions[:10]
    
    print(f"\n📊 Toplam {len(all_decisions)} karar bulundu")
    print(f"📄 Son 10 karar HTML'e çevriliyor...\n")
    
    total_html_created = 0
    
    for i, decision_data in enumerate(last_10_decisions, 1):
        try:
            print(f"[{i}/10] İşleniyor: {decision_data['title'][:50]}...")
            
            # HTML dosya adı oluştur
            html_filename = get_html_filename_from_url(decision_data['url'])
            
            # Çıktı yolu: html_output_path / folder_structure / html_filename
            html_output_file = html_output_path / decision_data['folder_structure'] / html_filename
            
            # HTML oluştur
            html_file = decision_to_html({
                'title': decision_data['title'],
                'url': decision_data['url'],
                'content': decision_data['content'],
                'metadata': decision_data['metadata'],
                'legislation': decision_data['legislation']
            }, html_output_file)
            
            if html_file:
                total_html_created += 1
                print(f"   ✓ HTML oluşturuldu: {html_filename}")
            else:
                print(f"   ✗ HTML oluşturulamadı: {html_filename}")
            
        except Exception as e:
            print(f"   ✗ Karar işlenirken hata: {e}")
            import traceback
            traceback.print_exc()
            continue
    
    print("\n" + "=" * 70)
    print(f"✅ İşlem tamamlandı!")
    print(f"📄 HTML oluşturulan: {total_html_created}/10")
    print(f"📂 HTML dosyaları: {html_output_path}")
    print("=" * 70)

if __name__ == "__main__":
    main()

