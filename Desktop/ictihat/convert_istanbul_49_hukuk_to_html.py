"""
İstanbul Bölge Adliye Mahkemesi 49. Hukuk Dairesi kararlarını HTML'e çeviren script
- Veritabanındaki tüm kararları HTML'e çevirir
- HTML dosyalarını veritabanı ile aynı klasöre kaydeder
"""
import sqlite3
import json
import re
import tempfile
from pathlib import Path
from typing import Dict, Optional

# Yollar
temp_dir = tempfile.gettempdir()
db_base_path = Path(temp_dir) / "adalet_pcloud" / "EVG_data" / "adalet" / "Yargıtay"
target_daire = "İstanbul Bölge Adliye Mahkemesi 49. Hukuk Dairesi"
target_db_path = db_base_path / target_daire / "decisions.db"

def decision_to_html(decision_data: Dict, output_path: Path) -> Optional[Path]:
    """Kararı HTML'e çevir ve kaydet"""
    try:
        title = decision_data.get('title', 'Karar')
        url = decision_data.get('url', '#')
        content = decision_data.get('content', 'İçerik bulunamadı')
        metadata = decision_data.get('metadata', {})
        legislation = decision_data.get('legislation', [])
        
        # URL'yi tam URL'ye çevir
        if url and not url.startswith('http'):
            if url.startswith('emsal-karar/'):
                full_url = f"https://bedesten.adalet.gov.tr/{url}"
            else:
                full_url = f"https://bedesten.adalet.gov.tr/{url.lstrip('/')}"
        else:
            full_url = url or '#'
        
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
                    <a href="{full_url}" target="_blank" class="url">{full_url}</a>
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
            <strong>📄 Kaynak:</strong> Adalet SQLite Veritabanı<br>
            <strong>💾 Format:</strong> SQLite → HTML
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

def get_html_filename_from_url(url: str, metadata: Dict) -> str:
    """URL veya metadata'dan HTML dosya adı oluştur"""
    # Önce metadata'dan dene
    esas_no = metadata.get('esasNo', '')
    karar_no = metadata.get('kararNo', '')
    karar_tarihi = metadata.get('kararTarihi', '')
    
    if esas_no and karar_no:
        esas_clean = re.sub(r'[<>:"/\\|?*]', '_', str(esas_no).replace('/', '_'))
        karar_clean = re.sub(r'[<>:"/\\|?*]', '_', str(karar_no).replace('/', '_'))
        if karar_tarihi:
            tarih_clean = re.sub(r'[<>:"/\\|?*]', '_', str(karar_tarihi).replace('.', '_').replace('/', '_'))
            return f"E_{esas_clean}_K_{karar_clean}_T_{tarih_clean}.html"
        return f"E_{esas_clean}_K_{karar_clean}.html"
    
    # URL'den documentId çıkar
    if url:
        if 'documentId=' in url:
            document_id = url.split('documentId=')[-1].split('&')[0]
            return f"document_{document_id}.html"
        elif 'id=' in url:
            doc_id = url.split('id=')[-1].split('&')[0]
            return f"id_{doc_id}.html"
    
    return "unknown.html"

def main():
    print("=" * 70)
    print(f"İSTANBUL BÖLGE ADLİYE MAHKEMESİ 49. HUKUK DAİRESİ → HTML")
    print("=" * 70)
    print()
    
    # Veritabanı dosyasını kontrol et
    if not target_db_path.exists():
        print(f"❌ Veritabanı dosyası bulunamadı: {target_db_path}")
        print(f"   Lütfen önce kararları indirin.")
        return
    
    print(f"✅ Veritabanı bulundu: {target_db_path}\n")
    
    # Veritabanından tüm kararları oku
    try:
        conn = sqlite3.connect(str(target_db_path), check_same_thread=False)
        cursor = conn.cursor()
        
        # Tüm kararları al
        cursor.execute("SELECT id, title, url, content, metadata_json, legislation_json FROM decisions ORDER BY rowid")
        rows = cursor.fetchall()
        conn.close()
        
        print(f"📄 Toplam {len(rows)} karar bulundu\n")
        
        if len(rows) == 0:
            print("❌ Veritabanında karar bulunamadı!")
            return
        
        # HTML çıktı klasörü (veritabanı ile aynı klasör)
        html_output_dir = target_db_path.parent
        
        print(f"📂 HTML dosyaları şu klasöre kaydedilecek: {html_output_dir}\n")
        
        total_html_created = 0
        
        for i, row in enumerate(rows, 1):
            try:
                decision_data = {
                    'id': row[0],
                    'title': row[1],
                    'url': row[2],
                    'content': row[3],
                    'metadata': json.loads(row[4]) if row[4] else {},
                    'legislation': json.loads(row[5]) if row[5] else []
                }
                
                title_short = decision_data['title'][:60] if decision_data['title'] else 'İsimsiz'
                print(f"[{i}/{len(rows)}] İşleniyor: {title_short}...")
                
                # HTML dosya adı oluştur
                html_filename = get_html_filename_from_url(decision_data['url'], decision_data['metadata'])
                
                # Çıktı yolu: veritabanı ile aynı klasör
                html_output_file = html_output_dir / html_filename
                
                # HTML oluştur
                html_file = decision_to_html(decision_data, html_output_file)
                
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
        print(f"📄 HTML oluşturulan: {total_html_created}/{len(rows)}")
        print(f"📂 HTML dosyaları: {html_output_dir}")
        print("=" * 70)
        
    except Exception as e:
        print(f"❌ Veritabanı okuma hatası: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()

