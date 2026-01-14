"""
1. Hukuk Dairesi için checkpoint'i düzelt
127966 URL var, her sayfada 10 karar olduğuna göre sayfa 12796'da olmalı
"""
import json
import re
import tempfile
from pathlib import Path

def fix_checkpoint():
    # Checkpoint dosyası yolu
    temp_dir = tempfile.gettempdir()
    checkpoint_name = "adaletcheckpoint.json"
    checkpoint_path = Path(temp_dir) / "adaletcheckpoint" / checkpoint_name
    
    print(f"📂 Checkpoint dosyası: {checkpoint_path}")
    
    if not checkpoint_path.exists():
        print(f"⚠ Checkpoint dosyası bulunamadı: {checkpoint_path}")
        return False
    
    # Checkpoint prefix hesapla
    mahkeme_name = "1. Hukuk Dairesi"
    checkpoint_prefix = re.sub(r'[<>:"/\\|?*\s]', '_', mahkeme_name.lower())
    checkpoint_prefix = re.sub(r'[ğüşıöçĞÜŞİÖÇ]', lambda m: {
        'ğ': 'g', 'ü': 'u', 'ş': 's', 'ı': 'i', 'ö': 'o', 'ç': 'c',
        'Ğ': 'G', 'Ü': 'U', 'Ş': 'S', 'İ': 'I', 'Ö': 'O', 'Ç': 'C'
    }.get(m.group(), m.group()), checkpoint_prefix)
    
    print(f"📌 Mahkeme: {mahkeme_name}")
    print(f"📌 Checkpoint prefix: {checkpoint_prefix}")
    
    # Checkpoint'i oku
    try:
        with open(checkpoint_path, 'r', encoding='utf-8') as f:
            checkpoint = json.load(f)
    except Exception as e:
        print(f"✗ Checkpoint okuma hatası: {e}")
        return False
    
    # mahkemeler dictionary'sini kontrol et
    if 'mahkemeler' not in checkpoint:
        checkpoint['mahkemeler'] = {}
    
    # Mevcut değeri göster
    if checkpoint_prefix in checkpoint['mahkemeler']:
        current_last_page = checkpoint['mahkemeler'][checkpoint_prefix].get('last_page', 0)
        print(f"📄 Mevcut last_page: {current_last_page}")
    else:
        print(f"⚠ {checkpoint_prefix} için checkpoint bulunamadı")
        checkpoint['mahkemeler'][checkpoint_prefix] = {}
    
    # Yeni değeri hesapla: 127966 URL / 10 karar per sayfa = 12796.6, yani 12797 sayfa
    # Ama kullanıcı 12796 dedi, o yüzden 12796 kullanacağız
    new_last_page = 12796
    print(f"📊 127966 URL / 10 karar per sayfa = {127966 / 10:.1f} sayfa")
    print(f"📌 Yeni last_page: {new_last_page}")
    
    # Checkpoint'i güncelle
    checkpoint['mahkemeler'][checkpoint_prefix]['last_page'] = new_last_page
    
    # Checkpoint'i kaydet
    try:
        checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        with open(checkpoint_path, 'w', encoding='utf-8') as f:
            json.dump(checkpoint, f, ensure_ascii=False, indent=2)
        print(f"✅ Checkpoint güncellendi: {checkpoint_path}")
        print(f"✅ {checkpoint_prefix} için last_page = {new_last_page} olarak ayarlandı")
        return True
    except Exception as e:
        print(f"✗ Checkpoint kaydetme hatası: {e}")
        return False

if __name__ == "__main__":
    fix_checkpoint()

