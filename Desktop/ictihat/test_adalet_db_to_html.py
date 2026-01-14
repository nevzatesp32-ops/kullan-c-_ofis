"""
Adalet Veritabanından kararları okuyup HTML'e çeviren script
- Tüm veritabanı dosyalarını tarar
- Son 20 kararı HTML'e çevirir
- Klasör yapısını korur
"""
import sqlite3
import json
import re
import tempfile
from pathlib import Path
from typing import Dict, Optional

# Yollar - Adalet için temp dizindeki pCloud veritabanları
temp_dir = tempfile.gettempdir()
db_base_path = Path(temp_dir) / "adalet_pcloud"
html_output_path = Path(temp_dir) / "adalet_html"

def decision_to_html(decision_data: Dict, output_path: Path) -> Optional[Path]:
    """Kararı HTML'e çevir ve kaydet"""
    try:
        title = decision_data.get('title', 'Karar')
        url = decision_data.get('url', '#')
        content = decision_data.get('content', 'İçerik bulunamadı')
        metadata = decision_data.get('metadata', {})
        legislation = decision_data.get('legislation', [])
        
        # URL'yi tam URL'ye çevir (yeni API formatı)
        if url and not url.startswith('http'):
            # Yeni API formatı: /emsal-karar/getDocumentContent?documentId={documentId}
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
    print("ADALET VERİTABANI → HTML SCRIPTİ (1. CEZA DAİRESİ - SON 20 KARAR)")
    print("=" * 70)
    print()
    
    # Çıktı klasörünü oluştur
    html_output_path.mkdir(parents=True, exist_ok=True)
    
    # 1. Ceza Dairesi veritabanını bul
    target_mahkeme = "1. Ceza Dairesi"
    db_files = []
    
    # Tüm veritabanı dosyalarını bul
    all_db_files = list(db_base_path.glob("**/decisions.db"))
    
    if not all_db_files:
        print(f"❌ Veritabanı dosyası bulunamadı: {db_base_path}")
        print(f"   Lütfen adalet.py scriptini çalıştırarak önce kararları indirin.")
        return
    
    # 1. Ceza Dairesi veritabanını bul (sadece tam eşleşme)
    import re
    for db_path in all_db_files:
        # Klasör yolunu kontrol et
        db_path_str = str(db_path)
        # Tam eşleşme kontrolü: "1. Ceza Dairesi" veya "1_Ceza_Dairesi" (nokta veya alt çizgi ile)
        # Ama "11. Ceza" veya "21. Ceza" olmamalı
        if re.search(r'[\\/]1[._]Ceza[._]Dairesi[\\/]', db_path_str) or \
           re.search(r'[\\/]1\.\s*Ceza\s+Dairesi[\\/]', db_path_str):
            db_files.append(db_path)
            print(f"✅ {target_mahkeme} veritabanı bulundu: {db_path}")
    
    if not db_files:
        print(f"❌ {target_mahkeme} veritabanı bulunamadı!")
        print(f"   Mevcut veritabanları:")
        for db_path in all_db_files[:10]:  # İlk 10'unu göster
            print(f"      - {db_path}")
        if len(all_db_files) > 10:
            print(f"      ... ve {len(all_db_files) - 10} tane daha")
        return
    
    print(f"📂 {len(db_files)} veritabanı dosyası bulundu\n")
    
    # Tüm kararları topla (id, db_path, row bilgileri ile)
    all_decisions = []
    
    for db_path in db_files:
        try:
            # Klasör yapısını koru (db_path'a göre)
            relative_path = db_path.relative_to(db_base_path)
            folder_structure = relative_path.parent
            
            # Dosya değiştirilme zamanını al (son kaydedilen kararları bulmak için)
            file_mtime = db_path.stat().st_mtime
            
            # Dosya değiştirilme zamanını al (son kaydedilen kararları bulmak için)
            import os
            file_mtime = os.path.getmtime(str(db_path))
            
            print(f"📂 Taranıyor: {relative_path}")
            
            conn = sqlite3.connect(str(db_path), check_same_thread=False)
            cursor = conn.cursor()
            
            # 1. Ceza Dairesi'nden son 20 kararı al
            # created_at sütunu varsa onu kullan, yoksa rowid kullan
            # Önce created_at sütununun varlığını kontrol et
            cursor.execute("PRAGMA table_info(decisions)")
            columns = [col[1] for col in cursor.fetchall()]
            has_created_at = 'created_at' in columns
            
            if has_created_at:
                cursor.execute("SELECT id, title, url, content, metadata_json, legislation_json, rowid, created_at FROM decisions ORDER BY created_at DESC, rowid DESC LIMIT 20")
            else:
                cursor.execute("SELECT id, title, url, content, metadata_json, legislation_json, rowid FROM decisions ORDER BY rowid DESC LIMIT 20")
            rows = cursor.fetchall()
            conn.close()
            
            print(f"   📄 {len(rows)} karar bulundu (son 20)")
            
            for row in rows:
                if has_created_at:
                    created_at = row[7] if len(row) > 7 else None
                else:
                    created_at = None
                
                all_decisions.append({
                    'id': row[0],
                    'title': row[1],
                    'url': row[2],
                    'content': row[3],
                    'metadata': json.loads(row[4]) if row[4] else {},
                    'legislation': json.loads(row[5]) if row[5] else [],
                    'db_path': db_path,
                    'folder_structure': folder_structure,
                    'file_mtime': file_mtime,  # Dosya değiştirilme zamanı
                    'rowid': row[6],  # rowid - en son eklenen kararlar için
                    'created_at': created_at,  # created_at - eğer varsa
                    'db_name': str(relative_path)  # Veritabanı adı (debug için)
                })
            
        except Exception as e:
            print(f"   ✗ Veritabanı işlenirken hata: {e}\n")
            import traceback
            traceback.print_exc()
            continue
    
    # Sıralama: created_at varsa onu kullan, yoksa dosya zamanı + rowid kullan
    # Bu şekilde gerçekten en son kaydedilen 20 kararı buluruz
    print(f"\n📊 Toplam {len(all_decisions)} karar toplandı ({target_mahkeme})")
    
    # created_at sütunu olan kararları kontrol et
    has_created_at_any = any(d.get('created_at') for d in all_decisions)
    
    if has_created_at_any:
        print(f"🔄 Sıralama yapılıyor (created_at)...")
        # created_at'e göre sırala (None olanlar en sonda)
        all_decisions.sort(key=lambda x: (x.get('created_at') is None, x.get('created_at') or ''), reverse=True)
    else:
        print(f"🔄 Sıralama yapılıyor (dosya zamanı + rowid)...")
        # Dosya zamanı + rowid'ye göre sırala
        all_decisions.sort(key=lambda x: (x['file_mtime'], x['rowid']), reverse=True)
    
    # En fazla 20 karar al
    last_20_decisions = all_decisions[:20]
    
    print(f"\n📊 {target_mahkeme} için {len(all_decisions)} karar bulundu")
    print(f"📄 Son {len(last_20_decisions)} karar HTML'e çevriliyor...\n")
    
    total_html_created = 0
    
    for i, decision_data in enumerate(last_20_decisions, 1):
        try:
            print(f"[{i}/20] İşleniyor: {decision_data['title'][:60]}...")
            
            # HTML dosya adı oluştur
            html_filename = get_html_filename_from_url(decision_data['url'], decision_data['metadata'])
            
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
                print(f"   📍 Yol: {html_file.absolute()}")
            else:
                print(f"   ✗ HTML oluşturulamadı: {html_filename}")
            
        except Exception as e:
            print(f"   ✗ Karar işlenirken hata: {e}")
            import traceback
            traceback.print_exc()
            continue
    
    print("\n" + "=" * 70)
    print(f"✅ İşlem tamamlandı!")
    print(f"📄 HTML oluşturulan: {total_html_created}/20")
    print(f"📂 HTML dosyaları: {html_output_path}")
    print("=" * 70)

if __name__ == "__main__":
    main()

