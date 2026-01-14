"""
Karar JSON dosyalarını HTML formatında görüntülemek için script
Kullanım: python view_decision.py [json_dosya_adi]
"""
import json
import sys
import os
from pathlib import Path

def create_html_viewer(json_file_path):
    """JSON dosyasından HTML görüntüleyici oluştur"""
    try:
        with open(json_file_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        
        # Liste formatında mı yoksa tek obje mi?
        if isinstance(data, list):
            if len(data) == 0:
                print("❌ JSON dosyası boş!")
                return
            decision = data[0]
        else:
            decision = data
        
        title = decision.get('title', 'Karar')
        url = decision.get('url', '#')
        content = decision.get('content', 'İçerik bulunamadı')
        metadata = decision.get('metadata', {})
        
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
        .back-button {{
            display: inline-block;
            margin-bottom: 20px;
            padding: 10px 20px;
            background-color: #667eea;
            color: white;
            text-decoration: none;
            border-radius: 5px;
            transition: background-color 0.3s;
        }}
        .back-button:hover {{
            background-color: #764ba2;
        }}
        @media print {{
            body {{
                background: white;
                padding: 0;
            }}
            .container {{
                box-shadow: none;
            }}
            .back-button {{
                display: none;
            }}
        }}
    </style>
</head>
<body>
    <div class="container">
        <a href="javascript:history.back()" class="back-button">← Geri</a>
        
        <h1>{title}</h1>
        
        <div class="metadata">
            <div class="metadata-item">
                <span class="metadata-label">URL:</span>
                <span class="metadata-value">
                    <a href="{url}" target="_blank" class="url">{url}</a>
                </span>
            </div>
"""
        
        # Metadata bilgilerini ekle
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
            <strong>📄 Kaynak:</strong> {os.path.basename(json_file_path)}<br>
            <strong>💾 Format:</strong> JSON → HTML (Otomatik dönüştürme)
        </div>
    </div>
</body>
</html>
"""
        
        # HTML dosyasını kaydet
        html_file = Path(json_file_path).with_suffix('.html')
        with open(html_file, 'w', encoding='utf-8') as f:
            f.write(html_content)
        
        print(f"✅ HTML görüntüleyici oluşturuldu: {html_file}")
        print(f"📂 Tarayıcıda açmak için: {html_file.absolute()}")
        
        return html_file
        
    except FileNotFoundError:
        print(f"❌ Dosya bulunamadı: {json_file_path}")
        return None
    except json.JSONDecodeError as e:
        print(f"❌ JSON parse hatası: {e}")
        return None
    except Exception as e:
        print(f"❌ Hata: {e}")
        import traceback
        traceback.print_exc()
        return None

def list_all_decisions():
    """Tüm karar dosyalarını listele"""
    archive_dir = Path("archive")
    if not archive_dir.exists():
        print("❌ 'archive' klasörü bulunamadı!")
        return []
    
    json_files = list(archive_dir.glob("decision_*.json"))
    return sorted(json_files)

if __name__ == "__main__":
    if len(sys.argv) > 1:
        # Belirtilen dosyayı görüntüle
        json_file = sys.argv[1]
        if not os.path.exists(json_file):
            # Sadece dosya adı verilmişse archive klasöründe ara
            archive_file = Path("archive") / json_file
            if archive_file.exists():
                json_file = str(archive_file)
            else:
                print(f"❌ Dosya bulunamadı: {json_file}")
                sys.exit(1)
        
        create_html_viewer(json_file)
    else:
        # Tüm karar dosyalarını listele ve seçim yap
        decisions = list_all_decisions()
        
        if not decisions:
            print("❌ Hiç karar dosyası bulunamadı!")
            sys.exit(1)
        
        print(f"\n📚 Toplam {len(decisions)} karar dosyası bulundu:\n")
        for i, decision_file in enumerate(decisions, 1):
            print(f"{i}. {decision_file.name}")
        
        print("\n" + "="*50)
        print("Kullanım:")
        print("  python view_decision.py [dosya_adi.json]")
        print("  veya")
        print("  python view_decision.py archive/decision_*.json")
        print("="*50)
















