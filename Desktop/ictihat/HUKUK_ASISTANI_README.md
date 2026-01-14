# ⚖️ Hukuk Asistanı - Kullanım Kılavuzu

Yargıtay kararlarına dayalı hukuk danışmanlığı uygulaması.

## 🚀 Kurulum

### 1. Gerekli Paketleri Yükleyin

```bash
pip install -r requirements.txt
```

### 2. Ollama Cloud'a Giriş Yapın

Ollama cloud modellerini kullanmak için önce giriş yapmanız gerekiyor:

```bash
ollama signin
```

Bu komut sizi tarayıcıda giriş sayfasına yönlendirecektir. Ollama hesabınızla giriş yapın.

### 3. Cloud Modelini Kontrol Edin

`gpt-oss:120b-cloud` modelinin hazır olduğundan emin olun:

```bash
ollama list
```

Eğer model listede yoksa, ilk kullanımda otomatik olarak indirilecektir.

## 📱 Uygulamayı Çalıştırma

Streamlit uygulamasını başlatmak için:

```bash
streamlit run app.py
```

Tarayıcınızda otomatik olarak açılacaktır (genellikle http://localhost:8501).

## 💡 Kullanım

1. **Soru Sorun**: Chat kutusuna hukuk sorusu yazın
2. **Anahtar Kelimeler**: AI otomatik olarak uygun anahtar kelimeleri çıkarır
3. **Arama**: Yargıtay kararlarında otomatik arama yapılır
4. **Cevap**: AI bulunan kararları değerlendirerek cevap verir
5. **Kaynaklar**: Cevabın altında ilgili Yargıtay kararlarını görebilirsiniz

## 🔧 Özellikler

- ✅ Ollama Cloud modeli kullanımı (gpt-oss:120b-cloud)
- ✅ Otomatik keyword extraction
- ✅ Yargıtay kararlarında FTS5 arama
- ✅ AI destekli cevap üretimi
- ✅ Kaynak kararların gösterimi
- ✅ Chat geçmişi
- ✅ Modern ve kullanıcı dostu arayüz

## ⚠️ Notlar

- İlk kullanımda Ollama cloud'a giriş yapmanız gerekebilir
- Arama sonuçları `adalet.py` dosyasındaki veritabanlarına dayanmaktadır
- AI cevapları yalnızca bilgilendirme amaçlıdır, resmi hukuki danışmanlık değildir
- Model yanıt süresi internet bağlantınıza bağlıdır

## 🐛 Sorun Giderme

### Ollama Cloud'a bağlanamıyorum
- `ollama signin` komutunu tekrar çalıştırın
- Ollama hesabınızın aktif olduğundan emin olun

### Model bulunamadı hatası
- `ollama list` ile mevcut modelleri kontrol edin
- İlk kullanımda model otomatik indirilir, biraz bekleyin

### Arama sonucu bulunamadı
- Sorunuzu farklı kelimelerle tekrar deneyin
- Daha spesifik sorular sorun

## 📝 Örnek Sorular

- "Boşanma davasında mal paylaşımı nasıl yapılır?"
- "İş sözleşmesi feshi durumunda tazminat hakları nelerdir?"
- "Kira sözleşmesi feshi için gerekli şartlar nelerdir?"




