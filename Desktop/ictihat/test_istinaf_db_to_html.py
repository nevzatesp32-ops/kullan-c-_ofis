"""
İstinaf Veritabanından kararları okuyup HTML'e çeviren test scripti
- Tüm veritabanı dosyalarını tarar
- Son 10 kararı HTML'e çevirir
- Klasör yapısını korur
"""
import sqlite3
import json
import re
import tempfile
from pathlib import Path
from typing import Dict, Optional

def _fallback_path(primary: Path, fallback: Path) -> Path:
    """Birincil yol yoksa fallback kullan."""
    return primary if primary.drive and primary.exists() else fallback

# Varsayılan yollar (kullanıcı seçimli, fallback: proje içi)
ISTINAF_DB_BASE = _fallback_path(Path(r"P:\EVG_data\istinaf"), Path("EVG_data/istinaf"))
ISTINAF_HTML_OUT = _fallback_path(Path(r"P:\EVG_data\kararlar\html\istinaf"), Path("html_output/istinaf"))
YARGITAY_DB_BASE = Path(tempfile.gettempdir()) / "yargitay_pcloud" / "EVG_data" / "yargitay"
YARGITAY_HTML_OUT = _fallback_path(Path(r"P:\EVG_data\kararlar\html\yargitay"), Path("html_output/yargitay"))

def clean_decision_content(content: str) -> str:
    """Karar içeriğinden gereksiz metadata bilgilerini temizle"""
    if not content:
        return content
    
    # Önce tüm içeriği tek bir string olarak işle (satır satır değil)
    # Karar metninin başındaki gereksiz kısmı kaldır
    
        # 1. T.C. ile başlayan ve mahkeme bilgilerini içeren kısmı kaldır (daha geniş pattern)
        # Örnek: "T.C.İSTANBULBÖLGE ADLİYE MAHKEMESİ3. HUKUK DAİRESİESAS NO : 2019/754KARAR NO : 2019/1138"
        # Bu pattern, T.C. ile başlayıp KARAR NO'ya kadar olan tüm kısmı yakalar
        content = re.sub(
            r'T\.C\.[^\n]*?BÖLGE\s*ADLİYE\s*MAHKEMESİ[^\n]*?KARAR\s*NO\s*:\s*[^\n]*?',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        
        # 1b. Eğer hala T.C. ile başlayan kısımlar varsa (daha basit pattern)
        content = re.sub(
            r'T\.C\.[A-ZİĞÜŞÖÇ\s]*BÖLGE\s*ADLİYE\s*MAHKEMESİ[^\n]*?ESAS\s*NO[^\n]*?KARAR\s*NO[^\n]*?',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        
        # 2. "T Ü R K M İ L L E T İ A D I N A K A R A R" gibi boşluklu başlıkları kaldır
        # Hem boşluklu hem de boşluksuz versiyonları yakala
        content = re.sub(
            r'T\s*Ü\s*R\s*K\s*M\s*İ\s*L\s*L\s*E\s*T\s*İ\s*A\s*D\s*I\s*N\s*A\s*K\s*A\s*R\s*A\s*R[^\n]*',
            '',
            content,
            flags=re.IGNORECASE
        )
        # Boşluksuz versiyon
        content = re.sub(
            r'TÜRKMİLLETİADINAKARAR[^\n]*',
            '',
            content,
            flags=re.IGNORECASE
        )
        
        # 3. "İNCELENEN KARARINMAHKEMESİ" ve "ARA KA" içeren kısımları kaldır
        # Aralarındaki tüm karakterleri de yakala
        content = re.sub(
            r'İNCELENEN\s*KARARINMAHKEMESİ[^\n]*?ARA\s*KA[^\n]*',
            '',
            content,
            flags=re.IGNORECASE | re.DOTALL
        )
        # Sadece "İNCELENEN KARARINMAHKEMESİ" içeren satırları da kaldır
        content = re.sub(
            r'İNCELENEN\s*KARARINMAHKEMESİ[^\n]*',
            '',
            content,
            flags=re.IGNORECASE
        )
        # Sadece "ARA KA" içeren satırları da kaldır
        content = re.sub(
            r'ARA\s*KA[^\n]*',
            '',
            content,
            flags=re.IGNORECASE
        )
    
    # 4. URL ve metadata bilgilerini kaldır
    content = re.sub(
        r'URL\s*:\s*https?://emsal\.uyap\.gov\.tr[^\n]*',
        '',
        content,
        flags=re.IGNORECASE
    )
    
    # 5. Fmty, Fmc, Fmte, Fmu, Ptid, Tid, Sid gibi metadata satırlarını kaldır
    metadata_patterns = [
        r'Fmty\s*:\s*[^\n]*',
        r'Fmc\s*:\s*[^\n]*',
        r'Fmte\s*:\s*[^\n]*',
        r'Fmu\s*:\s*[^\n]*',
        r'Ptid\s*:\s*[^\n]*',
        r'Tid\s*:\s*[^\n]*',
        r'Sid\s*:\s*[^\n]*',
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
        
        # Boş satırları koru ama fazla boş satırları azalt
        if not line_stripped:
            if not skip_next_empty:
                cleaned_lines.append('')
                skip_next_empty = True
            continue
        
        skip_next_empty = False
        
        # Kalan gereksiz pattern'leri kontrol et
        should_skip = False
        
        # T.C. ile başlayan ve sadece mahkeme bilgilerini içeren satırlar
        if re.search(r'^T\.C\.[A-ZİĞÜŞÖÇ\s]*BÖLGE\s*ADLİYE\s*MAHKEMESİ', line_stripped, re.IGNORECASE):
            # Eğer sadece mahkeme bilgileri varsa (ESAS NO, KARAR NO gibi) atla
            if re.search(r'ESAS\s*NO|KARAR\s*NO', line_stripped, re.IGNORECASE):
                should_skip = True
        
        # "İNCELENEN KARARINMAHKEMESİ" veya "ARA KA" içeren satırlar
        if 'İNCELENEN KARARINMAHKEMESİ' in line_stripped or 'ARA KA' in line_stripped:
            should_skip = True
        
        # Metadata kalıntıları
        if re.search(r'^(URL|Fmty|Fmc|Fmte|Fmu|Ptid|Tid|Sid)\s*:', line_stripped, re.IGNORECASE):
            should_skip = True
        
        if re.search(r'https?://emsal\.uyap\.gov\.tr', line_stripped, re.IGNORECASE):
            should_skip = True
        
        if should_skip:
            continue
        
        cleaned_lines.append(line)
    
    # Temizlenmiş içeriği birleştir
    cleaned_content = '\n'.join(cleaned_lines)
    
    # Fazla boş satırları temizle (3'ten fazla ardışık boş satırı 2'ye indir)
    cleaned_content = re.sub(r'\n{4,}', '\n\n\n', cleaned_content)
    
    # Başındaki ve sonundaki boşlukları temizle
    cleaned_content = cleaned_content.strip()
    
    return cleaned_content

def decision_to_html(decision_data: Dict, output_path: Path, court_type: str) -> Optional[Path]:
    """Kararı HTML'e çevir ve kaydet"""
    try:
        title = decision_data.get('title', 'Karar')
        url = decision_data.get('url', '#')
        content = decision_data.get('content', 'İçerik bulunamadı')
        metadata = decision_data.get('metadata', {})
        legislation = decision_data.get('legislation', [])
        
        # Not: Temizleme kaldırıldı - veritabanındaki içeriği olduğu gibi göster
        # content = clean_decision_content(content)
        
        # URL'yi tam URL'ye çevir
        if url and not url.startswith('http'):
            base = "https://emsal.uyap.gov.tr/" if court_type == "istinaf" else "https://karararama.yargitay.gov.tr/"
            full_url = f"{base}{url.lstrip('/')}"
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
            <strong>📄 Kaynak:</strong> {court_type.title()} SQLite Veritabanı<br>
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

def get_folder_structure_from_metadata(metadata: Dict, court_type: str) -> Path:
    """Metadata'dan klasör yapısı oluştur"""
    daire = metadata.get('daire', '')
    if court_type == "istinaf":
        folder_parts = ['Bölge Adliye Mahkemesi', 'unknown', 'unknown']
        if daire:
            if 'Bölge Adliye Mahkemesi' in daire:
                sehir_match = re.match(r'^([A-Za-zğüşıöçĞÜŞİÖÇ\s]+?)\s+Bölge Adliye Mahkemesi', daire)
                if sehir_match:
                    sehir = sehir_match.group(1).strip()
                    folder_parts[1] = f"{sehir} Bölge Adliye Mahkemesi"
                
                daire_match = re.search(r'(\d+)\.\s*Hukuk Dairesi', daire)
                if daire_match:
                    daire_no = daire_match.group(1)
                    folder_parts[2] = f"{daire_no}. Hukuk Dairesi"
        return Path(*folder_parts)
    
    # Yargıtay için kategori/daire kırılımı
    category = 'Daireler'
    subfolder = 'unknown'
    if daire:
        daire_clean = daire.strip()
        daire_lower = daire_clean.lower()
        
        if 'hukuk genel kurulu' in daire_lower:
            category = 'Hukuk Genel Kurulu'
            subfolder = daire_clean
        elif 'ceza genel kurulu' in daire_lower:
            category = 'Ceza Genel Kurulu'
            subfolder = daire_clean
        elif 'hukuk dairesi' in daire_lower:
            category = 'Hukuk Daireleri'
            subfolder = daire_clean
        elif 'ceza dairesi' in daire_lower:
            category = 'Ceza Daireleri'
            subfolder = daire_clean
        elif 'başkanlar kurulu' in daire_lower:
            if 'hukuk' in daire_lower:
                category = 'Hukuk Daireleri Başkanlar Kurulu'
            elif 'ceza' in daire_lower:
                category = 'Ceza Daireleri Başkanlar Kurulu'
            else:
                category = 'Başkanlar Kurulu'
            subfolder = daire_clean
        elif 'kurulu' in daire_lower or 'kurul' in daire_lower:
            category = 'Kurullar'
            subfolder = daire_clean
        else:
            category = 'Daireler'
            subfolder = daire_clean
    
    return Path(category, subfolder)

def get_html_filename_from_metadata(metadata: Dict) -> str:
    """Metadata'dan HTML dosya adı oluştur"""
    esas_no = metadata.get('esasNo', '')
    karar_no = metadata.get('kararNo', '')
    karar_tarihi = metadata.get('kararTarihi', '')
    
    if esas_no and karar_no and karar_tarihi:
        esas_clean = re.sub(r'[<>:"/\\|?*]', '_', str(esas_no).replace('/', '_'))
        karar_clean = re.sub(r'[<>:"/\\|?*]', '_', str(karar_no).replace('/', '_'))
        tarih_clean = re.sub(r'[<>:"/\\|?*]', '_', str(karar_tarihi).replace('.', '_'))
        return f"E_{esas_clean}_K_{karar_clean}_T_{tarih_clean}.html"
    
    return "unknown.html"

def main():
    print("=" * 70)
    print("VERİTABANI → HTML TEST SCRIPTİ (İLK 10 KARAR)")
    print("=" * 70)
    print()
    
    choice = input("Hangi veri seti? (istinaf / yargitay) [yargitay]: ").strip().lower() or "yargitay"
    if choice not in ["istinaf", "yargitay"]:
        print("❌ Geçersiz seçim. 'istinaf' veya 'yargitay' girin.")
        return
    
    if choice == "istinaf":
        db_base_path = ISTINAF_DB_BASE
        html_output_path = ISTINAF_HTML_OUT
    else:
        db_base_path = YARGITAY_DB_BASE
        html_output_path = YARGITAY_HTML_OUT
    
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
            relative_path = db_path.relative_to(db_base_path)
            print(f"📂 Taranıyor: {relative_path}")
            
            conn = sqlite3.connect(str(db_path), check_same_thread=False)
            cursor = conn.cursor()
            
            # Tüm kararları id ile birlikte al (id ASC - ilk 10)
            cursor.execute("SELECT id, title, url, content, metadata_json, legislation_json FROM decisions ORDER BY id ASC")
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
                    'db_path': db_path
                })
            
        except Exception as e:
            print(f"   ✗ Veritabanı işlenirken hata: {e}\n")
            continue
    
    # ID'ye göre sırala (ASC) ve ilk 10 kararı al
    all_decisions.sort(key=lambda x: x['id'])
    first_10_decisions = all_decisions[:10]
    
    print(f"\n📊 Toplam {len(all_decisions)} karar bulundu")
    print(f"📄 İlk 10 karar HTML'e çevriliyor...\n")
    
    total_html_created = 0
    
    for i, decision_data in enumerate(first_10_decisions, 1):
        try:
            print(f"[{i}/10] İşleniyor: {decision_data['title'][:50]}...")
            
            # Metadata'dan klasör yapısını ve dosya adını oluştur
            folder_structure = get_folder_structure_from_metadata(decision_data['metadata'], choice)
            html_filename = get_html_filename_from_metadata(decision_data['metadata'])
            
            # Çıktı yolu: html_output_path / folder_structure / html_filename
            html_output_file = html_output_path / folder_structure / html_filename
            
            # HTML oluştur
            html_file = decision_to_html({
                'title': decision_data['title'],
                'url': decision_data['url'],
                'content': decision_data['content'],
                'metadata': decision_data['metadata'],
                'legislation': decision_data['legislation']
            }, html_output_file, choice)
            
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
    print(f"📄 HTML oluşturulan: {total_html_created}/10")
    print(f"📂 HTML dosyaları: {html_output_path}")
    print("=" * 70)

if __name__ == "__main__":
    main()

