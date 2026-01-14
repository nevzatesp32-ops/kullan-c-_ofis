"""
Belirli bir mahkeme için checkpoint'i resetle veya last_page değerini düşür
"""
import json
import sys
from pathlib import Path
import tempfile

def reset_mahkeme_checkpoint(mahkeme_name: str, reset_to_page: int = 1):
    """Belirli bir mahkeme için checkpoint'i resetle"""
    temp_dir = tempfile.gettempdir()
    checkpoint_name = "adaletcheckpoint.json"
    temp_checkpoint = Path(temp_dir) / "adaletcheckpoint" / checkpoint_name
    
    # Checkpoint prefix oluştur
    import re
    checkpoint_prefix = re.sub(r'[<>:"/\\|?*\s]', '_', mahkeme_name.lower())
    checkpoint_prefix = re.sub(r'[ğüşıöçĞÜŞİÖÇ]', lambda m: {
        'ğ': 'g', 'ü': 'u', 'ş': 's', 'ı': 'i', 'ö': 'o', 'ç': 'c',
        'Ğ': 'G', 'Ü': 'U', 'Ş': 'S', 'İ': 'I', 'Ö': 'O', 'Ç': 'C'
    }.get(m.group(), m.group()), checkpoint_prefix)
    
    print(f"📌 Mahkeme: {mahkeme_name}")
    print(f"📌 Checkpoint prefix: {checkpoint_prefix}")
    print(f"📌 Checkpoint dosyası: {temp_checkpoint}")
    
    if not temp_checkpoint.exists():
        print(f"⚠ Checkpoint dosyası bulunamadı: {temp_checkpoint}")
        print("ℹ️  pCloud'dan indirmeyi deneyin veya script'i çalıştırın")
        return False
    
    # Checkpoint'i oku
    try:
        with open(temp_checkpoint, 'r', encoding='utf-8') as f:
            checkpoint = json.load(f)
    except Exception as e:
        print(f"✗ Checkpoint okuma hatası: {e}")
        return False
    
    # mahkemeler dictionary'sini kontrol et
    if 'mahkemeler' not in checkpoint:
        checkpoint['mahkemeler'] = {}
    
    # Mahkeme checkpoint'ini kontrol et
    if checkpoint_prefix in checkpoint['mahkemeler']:
        old_last_page = checkpoint['mahkemeler'][checkpoint_prefix].get('last_page', 'Yok')
        old_sonkarar = checkpoint['mahkemeler'][checkpoint_prefix].get('sonkarar', 'Yok')
        
        print(f"\n📊 Mevcut checkpoint bilgileri:")
        print(f"   └─ last_page: {old_last_page}")
        print(f"   └─ sonkarar: {old_sonkarar}")
        
        # Resetle
        if reset_to_page == 1:
            # Tamamen sil
            del checkpoint['mahkemeler'][checkpoint_prefix]
            print(f"\n✅ Checkpoint resetlendi (tamamen silindi)")
        else:
            # last_page'i güncelle
            checkpoint['mahkemeler'][checkpoint_prefix]['last_page'] = reset_to_page
            print(f"\n✅ Checkpoint güncellendi: last_page = {reset_to_page}")
    else:
        print(f"\nℹ️  Bu mahkeme için checkpoint bulunamadı (zaten resetlenmiş olabilir)")
        return True
    
    # Checkpoint'i kaydet
    try:
        temp_checkpoint.parent.mkdir(parents=True, exist_ok=True)
        with open(temp_checkpoint, 'w', encoding='utf-8') as f:
            json.dump(checkpoint, f, ensure_ascii=False, indent=2)
        print(f"✅ Checkpoint kaydedildi: {temp_checkpoint}")
        
        # pCloud'a yükle (eğer pCloud kullanılıyorsa)
        print(f"\nℹ️  pCloud'a yüklemek için script'i tekrar çalıştırın veya manuel yükleyin")
        
        return True
    except Exception as e:
        print(f"✗ Checkpoint kayıt hatası: {e}")
        return False

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Kullanım: python reset_checkpoint_mahkeme.py <mahkeme_adı> [reset_to_page]")
        print("Örnek: python reset_checkpoint_mahkeme.py '12. Hukuk Dairesi'")
        print("Örnek: python reset_checkpoint_mahkeme.py '12. Hukuk Dairesi' 1")
        sys.exit(1)
    
    mahkeme_name = sys.argv[1]
    reset_to_page = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    
    reset_mahkeme_checkpoint(mahkeme_name, reset_to_page)

