# LEXPERA İçtihat Arama ve Arşivleme

LEXPERA sitesinden içtihat (karar) araması yapıp sonuçları arşivleyen Python scripti.

## Özellikler

- ✅ Otomatik cookie yönetimi (Playwright ile)
- ✅ Bir kez giriş yap, sonra otomatik kullan
- ✅ JSON ve CSV formatında kayıt
- ✅ Email/password gerektirmez (tarayıcıda giriş yaparsınız)

## Kurulum

1. **Bağımlılıkları yükle:**
```bash
pip install -r requirements.txt
```

2. **Playwright tarayıcısını yükle:**
```bash
playwright install chromium
```

## Kullanım

1. **Scripti çalıştır:**
   - **Windows'ta:** `run.bat` dosyasına çift tıklayın VEYA
   - **PowerShell'de:** `.\run.ps1` VEYA
   - **Manuel:** `python lexpera_scraper.py` (Python PATH'te ise)

2. **İlk çalıştırmada:**
   - Tarayıcı otomatik açılacak
   - LEXPERA'ya giriş yapın
   - Giriş yaptıktan sonra Enter'a basın
   - Profil kaydedilecek, sonraki seferlerde otomatik kullanılacak

3. **Arama yapın:**
   - Arama kelimesini girin
   - Sonuçlar `archive/` klasörüne JSON ve CSV olarak kaydedilir

## Çıktı Formatları

- **JSON**: `archive/search_{kelime}_results.json` - Programatik kullanım için
- **CSV**: `archive/search_{kelime}_results.csv` - Excel'de açılabilir

## Notlar

- İlk girişten sonra `browser_context/` klasörü oluşur (tarayıcı profili)
- Bu klasörü silerseniz tekrar giriş yapmanız gerekir
- Cookie'ler otomatik yönetilir, manuel müdahale gerekmez

## Sonraki Adımlar

- [ ] Sayfalama desteği (25.155 sonuç için)
- [ ] Karar detaylarını indirme
- [ ] Rate limiting
- [ ] İlerleme takibi (progress bar)

