"""
Mevcut JSON dosyalarını temizleyerek sadece temel bilgileri tutar
(network_requests, network_responses, html_length, content_length kaldırılır)
"""
import json
import os
from pathlib import Path

def cleanup_json_file(json_file):
    """JSON dosyasını temizle - sadece temel bilgileri tut"""
    try:
        with open(json_file, 'r', encoding='utf-8') as f:
            data = json.load(f)
        
        # Liste formatında mı yoksa tek obje mi?
        if isinstance(data, list):
            cleaned_data = []
            for item in data:
                cleaned_item = {
                    'title': item.get('title'),
                    'url': item.get('url'),
                    'content': item.get('content'),
                    'metadata': item.get('metadata', {})
                }
                cleaned_data.append(cleaned_item)
        else:
            cleaned_data = {
                'title': data.get('title'),
                'url': data.get('url'),
                'content': data.get('content'),
                'metadata': data.get('metadata', {})
            }
        
        # Yedek oluştur
        backup_file = json_file.with_suffix('.json.backup')
        if not backup_file.exists():
            with open(backup_file, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            print(f"  💾 Yedek oluşturuldu: {backup_file.name}")
        
        # Temizlenmiş veriyi kaydet
        with open(json_file, 'w', encoding='utf-8') as f:
            json.dump(cleaned_data, f, indent=2, ensure_ascii=False)
        
        # Dosya boyutlarını karşılaştır
        original_size = backup_file.stat().st_size if backup_file.exists() else 0
        new_size = json_file.stat().st_size
        
        print(f"  ✓ {json_file.name} temizlendi")
        if original_size > 0:
            reduction = ((original_size - new_size) / original_size) * 100
            print(f"    📉 Boyut: {original_size:,} → {new_size:,} byte (%{reduction:.1f} azalma)")
        
        return True
        
    except Exception as e:
        print(f"  ✗ Hata: {e}")
        return False

if __name__ == "__main__":
    archive_dir = Path("archive")
    if not archive_dir.exists():
        print("❌ 'archive' klasörü bulunamadı!")
        exit(1)
    
    json_files = list(archive_dir.glob("decision_*.json"))
    
    if not json_files:
        print("❌ Hiç karar JSON dosyası bulunamadı!")
        exit(1)
    
    print(f"📁 {len(json_files)} JSON dosyası bulundu.\n")
    print("⚠️  Bu işlem gereksiz alanları (network_requests, network_responses, vb.) kaldıracak.")
    print("💾 Yedek dosyalar (.backup) oluşturulacak.\n")
    
    response = input("Devam etmek istiyor musunuz? (e/h): ").strip().lower()
    if response != 'e':
        print("❌ İşlem iptal edildi.")
        exit(0)
    
    print("\n🧹 Temizleme başlatılıyor...\n")
    
    success_count = 0
    for json_file in json_files:
        if cleanup_json_file(json_file):
            success_count += 1
    
    print(f"\n✅ {success_count}/{len(json_files)} dosya temizlendi!")
    print(f"📂 Yedek dosyalar: archive/*.backup")
















