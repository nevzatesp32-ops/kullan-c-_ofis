"""
Hukuk Asistanı - Streamlit Chat Arayüzü
Yargıtay kararlarına dayalı hukuk danışmanlığı
"""
import warnings
import logging
import sys

# Tüm uyarıları bastır
warnings.filterwarnings('ignore')

# Streamlit uyarılarını bastır
logging.getLogger('streamlit').setLevel(logging.CRITICAL)
logging.getLogger('streamlit.runtime.scriptrunner').setLevel(logging.CRITICAL)
logging.getLogger('streamlit.runtime.scriptrunner.script_runner').setLevel(logging.CRITICAL)

# ScriptRunContext uyarılarını bastır
import streamlit.runtime.scriptrunner.script_runner as script_runner
if hasattr(script_runner, 'get_script_run_ctx'):
    # Uyarıları bastırmak için
    pass

# Thread uyarılarını bastır (ScriptRunContext uyarısı için)
import threading
import os
_original_bootstrap = threading.Thread._bootstrap_inner
def _silent_bootstrap(self):
    try:
        return _original_bootstrap(self)
    except:
        return None
threading.Thread._bootstrap_inner = _silent_bootstrap

# Streamlit runtime uyarılarını bastır
os.environ.setdefault('STREAMLIT_LOGGER_LEVEL', 'error')

# Ollama Cloud API Key'i environment variable'a ayarla
os.environ['OLLAMA_API_KEY'] = 'b9677c24fc0d4b3d89005d1f72f07273.3wpsyvMnmSrrOiPnzd04003Z'

import streamlit as st
from ollama import Client
from adalet import YargitayScraperSQLite
import re
from typing import List, Dict, Optional
import os
import time
import json

# Sayfa ayarları
st.set_page_config(
    page_title="Hukuk Asistanı",
    page_icon="⚖️",
    layout="wide",
    initial_sidebar_state="expanded"
)

# CSS stilleri
st.markdown("""
<style>
    .stChatMessage {
        padding: 1rem;
    }
    .main-header {
        text-align: center;
        padding: 2rem 0;
        border-bottom: 2px solid #e0e0e0;
        margin-bottom: 2rem;
    }
    .info-box {
        padding: 1rem;
        border-radius: 0.5rem;
        background-color: #f0f2f6;
        margin: 1rem 0;
    }
    /* Butonlar için açık renkli çerçeve (hover öncesi) */
    button[kind="primary"], button[kind="secondary"] {
        border: 2px solid #d0d0d0 !important;
        background-color: #f8f9fa !important;
        color: #333 !important;
    }
    button[kind="primary"]:hover, button[kind="secondary"]:hover {
        border: 2px solid #b0b0b0 !important;
        background-color: #e9ecef !important;
    }
    /* Streamlit butonları için genel stil */
    .stButton > button {
        border: 2px solid #d0d0d0 !important;
        background-color: #f8f9fa !important;
        color: #333 !important;
        border-radius: 0.5rem !important;
    }
    .stButton > button:hover {
        border: 2px solid #b0b0b0 !important;
        background-color: #e9ecef !important;
    }
</style>
""", unsafe_allow_html=True)

# Başlık
st.markdown('<div class="main-header"><h1>⚖️ Hukuk Asistanı</h1><p>Yargıtay kararları ve mevzuata dayalı hukuk danışmanlığı</p></div>', unsafe_allow_html=True)

# Scraper'ı başlat (cache ile - sadece bir kez yüklenir)
@st.cache_resource
def get_scraper():
    """YargitayScraperSQLite instance'ını cache'le"""
    try:
        scraper = YargitayScraperSQLite()
        return scraper
    except Exception as e:
        st.error(f"Scraper başlatılamadı: {e}")
        return None

scraper = get_scraper()

# Chat geçmişi için session state
if "messages" not in st.session_state:
    st.session_state.messages = []

# Kullanıcı adı için session state
if "user_name" not in st.session_state:
    st.session_state.user_name = None

# Ollama API ayarları
OLLAMA_API_URL = os.environ.get("OLLAMA_API_URL", "https://ollama.com")  # Ollama Cloud API URL
API_KEY_FILE = ".ollama_api_key"

def load_api_key():
    """API key'i environment variable'dan veya dosyadan yükle"""
    # Önce environment variable'dan yükle
    env_key = os.environ.get("OLLAMA_API_KEY")
    if env_key:
        return env_key
    
    # Environment variable'da yoksa dosyadan yükle
    if os.path.exists(API_KEY_FILE):
        try:
            with open(API_KEY_FILE, 'r') as f:
                key = f.read().strip()
                if key:
                    return key
        except:
            pass
    
    return None

def save_api_key(key):
    """API key'i dosyaya kaydet"""
    try:
        with open(API_KEY_FILE, 'w') as f:
            f.write(key.strip())
        # Environment variable'a da kaydet
        os.environ["OLLAMA_API_KEY"] = key.strip()
        return True
    except Exception as e:
        return False

def content_to_html(content: str) -> str:
    """Karar metnini HTML formatına çevir"""
    if not content:
        return ""
    
    # Satırları paragraflara çevir
    lines = content.split('\n')
    html_lines = []
    
    for line in lines:
        line = line.strip()
        if line:
            # HTML karakterlerini escape et
            line = line.replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;')
            html_lines.append(f'<p style="margin: 0.5em 0; line-height: 1.6; white-space: pre-wrap;">{line}</p>')
        else:
            html_lines.append('<br>')
    
    return ''.join(html_lines)

# Session state'i başlat - environment variable'dan veya dosyadan yükle
if "ollama_api_key" not in st.session_state:
    # Önce environment variable'dan kontrol et
    env_key = os.environ.get("OLLAMA_API_KEY")
    if env_key:
        st.session_state.ollama_api_key = env_key
    else:
        # Yoksa dosyadan yükle
        loaded_key = load_api_key()
        st.session_state.ollama_api_key = loaded_key

# API key'i dosyaya da kaydet (kalıcılık için)
if st.session_state.ollama_api_key and not os.path.exists(API_KEY_FILE):
    save_api_key(st.session_state.ollama_api_key)

# Model adı için session state
if "ollama_model" not in st.session_state:
    st.session_state.ollama_model = "qwen3-coder:480b-cloud"  # Varsayılan model

MODEL_NAME = st.session_state.ollama_model  # Session state'ten model adını al

# Helper fonksiyon: Ollama API çağrısı
def chat_completion(messages, temperature=0.7, max_tokens=None):
    """Ollama Cloud API ile chat completion"""
    # API key (Ollama Cloud için gerekli)
    api_key = st.session_state.get("ollama_api_key") or load_api_key()
    
    if not api_key:
        raise Exception("Ollama API Key bulunamadı. Lütfen sidebar'dan API key'inizi girin.")
    
    # API URL'i al (session state'ten veya environment'tan)
    api_url = st.session_state.get("ollama_api_url") or os.environ.get("OLLAMA_API_URL", OLLAMA_API_URL)
    
    # Model adını al (session state'ten)
    model_name = st.session_state.get("ollama_model", "qwen3-coder:480b-cloud")
    
    # Ollama messages formatını hazırla
    ollama_messages = []
    for msg in messages:
        ollama_messages.append({
            "role": msg['role'],
            "content": msg['content']
        })
    
    try:
        # Ollama Client oluştur
        client = Client(
            host=api_url,
            headers={'Authorization': f'Bearer {api_key}'}
        )
        
        # Options hazırla
        options = {
            "temperature": temperature
        }
        if max_tokens:
            options["num_predict"] = max_tokens
        
        # API çağrısı yap (stream=False)
        response = client.chat(
            model=model_name,
            messages=ollama_messages,
            options=options,
            stream=False
        )
        
        # Response'u kontrol et
        if not response or "message" not in response:
            raise Exception("Ollama API'den geçerli bir cevap alınamadı.")
        
        # Message kontrolü
        if "content" not in response["message"]:
            raise Exception("Ollama API'den geçerli bir içerik alınamadı.")
        
        # Text'i al
        text = response["message"]["content"]
        
        if not text:
            raise Exception("Ollama API'den boş cevap alındı.")
        
        return text.strip()
        
    except Exception as e:
        # Hata mesajını daha anlaşılır yap
        error_msg = str(e)
        if "401" in error_msg or "unauthorized" in error_msg.lower() or "authentication" in error_msg.lower():
            raise Exception("Ollama API Key geçersiz veya eksik. Lütfen API key'inizi kontrol edin.")
        elif "429" in error_msg or "rate limit" in error_msg.lower():
            raise Exception("Ollama API rate limit aşıldı. Lütfen birkaç saniye bekleyip tekrar deneyin.")
        elif "timeout" in error_msg.lower():
            raise Exception("Ollama API çağrısı zaman aşımına uğradı. Lütfen tekrar deneyin.")
        else:
            raise Exception(f"Ollama API hatası: {error_msg}")

# AI ile hukuk sorusu kontrolü
def is_legal_question_ai(question: str) -> bool:
    """AI ile hukuk sorusu mu kontrol et"""
    try:
        answer = chat_completion(
            messages=[
                {
                    'role': 'system',
                    'content': """Kullanıcının sorusunu analiz et ve hukuki bir soru mu yoksa genel bir soru mu olduğunu belirle.

HUKUKİ SORU (HUKUK yaz):
- Hukuki konular, yasal durumlar, kanunlar, mahkeme kararları, Yargıtay
- Sözleşmeler, haklar, yükümlülükler, borçlar, alacaklar
- Dava süreçleri, yasal prosedürler, mahkeme süreçleri
- Hukuki terimler içeren sorular (dava, karar, hüküm, tazminat, miras, boşanma, nafaka, velayet, ipotek, rehin, icra, iflas, şirket, ortaklık, iş hukuku, işçi, işveren, sigorta, trafik kazası, zarar, suç, ceza, vergi, taşınmaz, gayrimenkul, satış vaadi, kira, sözleşme vb.)
- Yasal haklar, yasal durumlar, yasal süreçler hakkında sorular
- Kanun maddeleri, yasal düzenlemeler hakkında sorular

GENEL SORU (GENEL yaz):
- Sadece selamlaşma, tanışma
- Sadece kişisel sorular (asistan veya kullanıcı hakkında)
- Hukuk dışı konular (günlük sohbet, genel bilgi soruları)

ÖNEMLİ: Eğer soru hukuki bir konuya dokunuyorsa, hukuki terimler içeriyorsa veya yasal bir durum hakkında soru soruyorsa MUTLAKA "HUKUK" yaz.

Sadece "HUKUK" veya "GENEL" yaz, başka bir şey yazma."""
                },
                {
                    'role': 'user',
                    'content': f'Soru: "{question}"\n\nBu hukuki bir soru mu? (Sadece HUKUK veya GENEL yaz):'
                }
            ],
            temperature=0.1,
            max_tokens=10
        )
        
        answer = answer.upper().strip()
        # "HUKUK" kelimesini içeriyorsa hukuk sorusu
        if 'HUKUK' in answer:
            return True
        # "GENEL" kelimesini içeriyorsa genel soru
        elif 'GENEL' in answer:
            return False
        # Belirsiz durumda - hukuk sorusu kabul et (güvenli taraf)
        else:
            return True
        
    except Exception as e:
        # Hata durumunda - hukuk sorusu kabul et (güvenli taraf - arama yapılır)
        # API hatası durumunda arama yapılması daha iyi
        return True

# Basit cevap üretme fonksiyonu (fallback)
def _generate_simple_answer(results: List[Dict]) -> str:
    """Basit cevap üretme (fallback)"""
    if not results:
        return "Arama sonucu bulunamadı."
    
    answer = f"**Toplam {len(results)} karar bulundu:**\n\n"
    for i, result in enumerate(results[:3], 1):
        answer += f"{i}. **{result.get('title', 'Başlık yok')}**\n"
        snippet = result.get('snippet', '') or result.get('content', '')
        if snippet:
            answer += f"   {snippet[:200]}...\n\n"
    
    return answer

# Ön filtreleme fonksiyonu (Plan 4)
def filter_results(results: List[Dict], min_content_length: int = 200) -> List[Dict]:
    """Ön filtreleme: kısa metinleri, konu dışı olanları ve tekrarları temizle"""
    if not results:
        return []
    
    filtered = []
    seen_titles = set()
    seen_urls = set()
    
    for result in results:
        # URL kontrolü - tekrar kontrolü
        url = result.get('url', '')
        if url in seen_urls:
            continue
        seen_urls.add(url)
        
        # İçerik uzunluğu kontrolü
        content = result.get('content', '') or result.get('snippet', '')
        if not content or len(content.strip()) < min_content_length:
            continue
        
        # Başlık tekrar kontrolü
        title = result.get('title', '')
        if title in seen_titles:
            continue
        seen_titles.add(title)
        
        filtered.append(result)
    
    return filtered

# Cevap formatını parse et (Plan 7)
def parse_answer_format(answer: str) -> Dict[str, str]:
    """Cevabı Cevap, Yorum, Kaynaklar bölümlerine ayır"""
    result = {
        'answer': '',
        'comment': '',
        'sources': []
    }
    
    # Cevap bölümünü bul
    answer_match = re.search(r'Cevap:\s*(.*?)(?=\n\s*Yorum:|Kaynaklar:|$)', answer, re.DOTALL | re.IGNORECASE)
    if answer_match:
        result['answer'] = answer_match.group(1).strip()
    else:
        # Cevap başlığı yoksa, baştan Yorum veya Kaynaklar'a kadar olan kısmı al
        comment_match = re.search(r'Yorum:', answer, re.IGNORECASE)
        sources_match = re.search(r'Kaynaklar:', answer, re.IGNORECASE)
        
        end_pos = len(answer)
        if comment_match:
            end_pos = min(end_pos, comment_match.start())
        if sources_match:
            end_pos = min(end_pos, sources_match.start())
        
        result['answer'] = answer[:end_pos].strip()
    
    # Yorum bölümünü bul
    comment_match = re.search(r'Yorum:\s*(.*?)(?=\n\s*Kaynaklar:|$)', answer, re.DOTALL | re.IGNORECASE)
    if comment_match:
        result['comment'] = comment_match.group(1).strip()
    
    # Kaynaklar bölümünü bul
    sources_match = re.search(r'Kaynaklar:\s*(.*?)$', answer, re.DOTALL | re.IGNORECASE)
    if sources_match:
        sources_text = sources_match.group(1).strip()
        # Her satırı kaynak olarak ekle
        for line in sources_text.split('\n'):
            line = line.strip()
            if line and (line.startswith('-') or line.startswith('•')):
                line = line.lstrip('- •').strip()
            if line:
                result['sources'].append(line)
    
    return result

# Takip sorusu kontrolü kaldırıldı - artık kullanılmıyor

# Keyword extraction fonksiyonu
def extract_keywords(question: str) -> List[str]:
    """Ollama ile keyword çıkar"""
    try:
        # Daha basit ve nötr bir prompt - güvenlik filtresini tetiklememek için
        keywords_text = chat_completion(
            messages=[
                {
                    'role': 'system',
                    'content': """Metinden önemli kelimeleri çıkar. Sadece kelimeleri virgülle ayır, açıklama yapma."""
                },
                {
                    'role': 'user',
                    'content': f"Metin: {question}\n\nÖnemli kelimeler (virgülle ayrılmış):"
                }
            ],
            temperature=0.1,
            max_tokens=50
        )
        
        keywords_text = keywords_text.strip()
        
        # Keyword'leri parse et
        keywords = []
        for k in keywords_text.split(','):
            k = k.strip()
            # Soru kelimelerini ve kısa kelimeleri filtrele
            if k and len(k) > 2 and k.lower() not in ['hangi', 'nasıl', 'nedir', 'ne', 'kim', 'nerede', 'ne zaman', 'niçin', 'niye', 'olan', 'olmak', 've', 'ile', 'bir', 'bu', 'şu', 'o']:
                keywords.append(k)
        
        # Eğer AI keyword çıkaramadıysa, basit extraction kullan
        if not keywords:
            return _simple_keyword_extraction(question)
        
        return keywords[:5]  # En fazla 5 keyword
    except Exception as e:
        # Hata durumunda sessizce fallback kullan (güvenlik filtresi veya diğer hatalar)
        # Kullanıcıya uyarı gösterme - bu normal bir durum
        return _simple_keyword_extraction(question)

def _simple_keyword_extraction(question: str) -> List[str]:
    """Basit keyword extraction (fallback)"""
    stop_words = {'ve', 'ile', 'bir', 'bu', 'şu', 'o', 'için', 'hakkında', 
                 'nedir', 'nasıl', 'ne', 'mi', 'mı', 'mu', 'mü', 'olan', 
                 'olmak', 'oldu', 'olacak', 'var', 'yok', 'dır', 'dir', 
                 'hangi', 'kim', 'nerede', 'ne zaman', 'niçin', 'niye',
                 'nasıl', 'neden', 'hakkında', 'ile', 've', 'bir', 'bu'}
    
    words = re.findall(r'\b\w+\b', question.lower())
    keywords = [w for w in words if len(w) > 3 and w not in stop_words]
    return keywords[:5] if keywords else ['hukuk']

# Chat mesajlarını göster
for message in st.session_state.messages:
    with st.chat_message(message["role"]):
        st.markdown(message["content"])
        
        # Kaynakları göster (assistant mesajlarında)
        if message["role"] == "assistant" and "sources" in message and message["sources"]:
            with st.expander("📚 Kaynak Kararlar"):
                for i, source in enumerate(message["sources"], 1):
                    st.write(f"**{i}. {source.get('title', 'Başlık yok')}**")
                    st.caption(f"Kaynak: {source.get('db_source', 'Bilinmiyor')}")
                    snippet = source.get('snippet', '') or source.get('content', '')
                    if snippet:
                        st.text(snippet[:400] + "..." if len(snippet) > 400 else snippet)
                    
                    # Kaynağı Aç butonu
                    source_key = f"view_source_{message.get('id', 'msg')}_{i}"
                    if source_key not in st.session_state:
                        st.session_state[source_key] = False
                    
                    if st.button(f"📄 Kaynağı Aç", key=f"btn_view_{i}_{message.get('id', 'msg')}"):
                        st.session_state[source_key] = not st.session_state[source_key]
                    
                    # Karar metnini HTML olarak göster
                    if st.session_state[source_key]:
                        full_content = source.get('content', '') or source.get('snippet', '')
                        if full_content:
                            # Veritabanından tam içeriği al
                            url = source.get('url', '')
                            if url and scraper:
                                try:
                                    decision_data = scraper.get_decision_from_db(url, source)
                                    if decision_data and decision_data.get('content'):
                                        full_content = decision_data['content']
                                except:
                                    pass
                            
                            html_content = content_to_html(full_content)
                            st.markdown(f'<div style="background-color: #f8f9fa; padding: 1rem; border-radius: 0.5rem; margin-top: 1rem; max-height: 600px; overflow-y: auto;">{html_content}</div>', unsafe_allow_html=True)
                    
                    if i < len(message["sources"]):
                        st.divider()

# Kullanıcı girişi
if prompt := st.chat_input("Hukuk sorusu sorun..."):
    # API key kontrolü (Ollama Cloud için gerekli)
    api_key_check = st.session_state.get("ollama_api_key") or load_api_key()
    if not api_key_check:
        st.error("❌ Ollama API Key gerekli! Lütfen sidebar'dan API key'inizi girin.")
        st.stop()
    
    if scraper is None:
        st.error("❌ Scraper başlatılamadı. Lütfen adalet.py dosyasını kontrol edin.")
        st.stop()
    
    # Kullanıcı mesajını ekle
    st.session_state.messages.append({"role": "user", "content": prompt})
    with st.chat_message("user"):
        st.markdown(prompt)
    
    # Cevap üret
    with st.chat_message("assistant"):
        # results değişkenini başta tanımla (tüm durumlar için)
        results = []
        total_count = 0
        
        # Hukuk sorusu mu kontrol et (AI ile)
        is_legal = is_legal_question_ai(prompt)
        
        if not is_legal:
            # Hukuk sorusu değil - basit cevap ver, arama yapma
            answer = "Merhaba! Ben bir hukuk asistanıyım. Lütfen hukuki bir soru sorun, size Yargıtay kararlarına dayalı bilgi verebilirim."
            
            # Mesajı geçmişe ekle
            st.markdown(answer)
            st.session_state.messages.append({
                "role": "assistant",
                "content": answer,
                "sources": []
            })
        else:
            # Hukuk sorusu - arama yap ve cevap üret
            # 1. Keyword'leri çıkar
            with st.spinner("🔑 Anahtar kelimeler çıkarılıyor..."):
                keywords = extract_keywords(prompt)
            
            if keywords:
                st.info(f"🔑 **Anahtar kelimeler:** {', '.join(keywords)}")
            
            # 2. Kararları ara - CANLI WEB ARAMASI (Sayfalama ile) - Plan 1: Sadece içtihat
            formatted_results = []
            total_count = 0
            
            with st.spinner("🔍 Yargıtay kararlarında canlı arama yapılıyor..."):
                try:
                    # Keyword'leri birleştir (boşlukla - API phrase alanı için)
                    search_query = " ".join(keywords) if keywords else "hukuk"
                    
                    max_pages = 100  # Maksimum 100 sayfa dene (sınırsız)
                    page = 1
                    
                    # Sayfalama döngüsü - yeterli sonuç bulunana kadar veya max sayfa sayısına ulaşana kadar
                    while page <= max_pages:
                        # Canlı web araması yap
                        json_response = scraper.get_search_results(
                            query=search_query,
                            page=page,
                            page_size=20
                        )
                        
                        if not json_response:
                            # Sayfa alınamadı, bir sonraki sayfaya geç
                            page += 1
                            continue
                        
                        # Sonuçları parse et
                        parsed_results, page_total_count, filtered_count = scraper.parse_results(json_response)
                        
                        if page == 1:
                            total_count = page_total_count
                        
                        # Eğer bu sayfada sonuç yoksa, döngüden çık
                        if not parsed_results:
                            break
                        
                        # Karar detaylarını al (içerik için)
                        page_has_content = False
                        for result in parsed_results:
                            try:
                                # Karar detayını al
                                detail = scraper.get_decision_detail(result.get('url', ''))
                                content = ''
                                
                                if detail:
                                    content = detail.get('content', '')
                                    if content and len(content.strip()) > 100:  # En az 100 karakter içerik varsa
                                        page_has_content = True
                                        
                                        # Metadata bilgilerini al
                                        metadata = detail.get('metadata', {})
                                        
                                        formatted_results.append({
                                            'title': result.get('title', 'Başlık yok'),
                                            'content': content,  # Tam içerik (Plan 5: kısaltma yok)
                                            'url': result.get('url', ''),
                                            'db_source': result.get('daire', 'Bilinmiyor'),
                                            'daire': result.get('daire', '') or metadata.get('daire', ''),
                                            'esasNo': result.get('esasNo', '') or metadata.get('esasNo', ''),
                                            'kararNo': result.get('kararNo', '') or metadata.get('kararNo', ''),
                                            'kararTarihi': result.get('kararTarihi', '') or metadata.get('kararTarihi', ''),
                                            'snippet': content[:200] + "..." if len(content) > 200 else content
                                        })
                                        
                                else:
                                    # Detay alınamadıysa abstract'ı kontrol et
                                    abstract = result.get('abstract', '')
                                    if abstract and len(abstract.strip()) > 50:
                                        page_has_content = True
                                        formatted_results.append({
                                            'title': result.get('title', 'Başlık yok'),
                                            'content': abstract,
                                            'url': result.get('url', ''),
                                            'db_source': result.get('daire', 'Bilinmiyor'),
                                            'daire': result.get('daire', ''),
                                            'esasNo': result.get('esasNo', ''),
                                            'kararNo': result.get('kararNo', ''),
                                            'kararTarihi': result.get('kararTarihi', ''),
                                            'snippet': abstract[:200] + "..." if len(abstract) > 200 else abstract
                                        })
                                        
                            except Exception as e:
                                # Hata durumunda devam et
                                continue
                        
                        # Eğer bu sayfada içerik bulunduysa ve yeterli sonuç varsa, döngüden çık
                        
                        # Eğer bu sayfada hiç içerik yoksa ve henüz sonuç yoksa, bir sonraki sayfaya geç
                        if not page_has_content and len(formatted_results) == 0:
                            page += 1
                            continue
                        
                        # Eğer 20 sonuç toplandıysa döngüden çık (Plan 3: maksimum 10-20 karar)
                        if len(formatted_results) >= 20:
                            break
                        
                        # Bir sonraki sayfaya geç
                        page += 1
                    
                    # Maksimum 20 sonuç kullan (Plan 3)
                    formatted_results = formatted_results[:20]
                    
                    # Ön filtreleme uygula (Plan 4)
                    formatted_results = filter_results(formatted_results, min_content_length=200)
                    
                except Exception as e:
                    st.error(f"❌ Yargıtay arama hatası: {e}")
                    import traceback
                    st.error(f"Detay: {traceback.format_exc()}")
                    formatted_results = []
                    total_count = 0
            
            # Plan 1: Mevzuat araması kaldırıldı - sadece içtihat kullanılacak
            
            # Sonuçları birleştir (sadece Yargıtay kararları - Plan 1: AI mevzuat.adalet.gov.tr içtihat verileri dışına çıkamaz)
            results = formatted_results  # Mevzuat sonuçları kaldırıldı - sadece içtihat
            
            # Plan 4: Sonuç yoksa AI çağrılmaz
            if not results:
                answer = "Bu konuda mevzuat.adalet.gov.tr içtihatlarında sonuç bulunamadı."
                sources = []
            else:
                # Sonuç istatistiklerini göster
                yargitay_count = len(formatted_results)
                st.success(f"✅ **{yargitay_count} içtihat kararı bulundu** (Toplam: {total_count})")
                
                # Plan 5: Context Assembly - belirli formatta hazırla
                results_text = """Aşağıdaki metinler, mevzuat.adalet.gov.tr içtihat veritabanında yapılan arama sonucu elde edilmiştir.

Bu metinler dışında hiçbir bilgi veya kaynak kullanma.
Bilgi yoksa açıkça belirt.
Varsa yorum yaptığını özellikle belirt.

"""
                
                # Her karar için formatlanmış metin (Plan 5 formatı)
                for i, result in enumerate(results, 1):
                    # Metadata'dan bilgileri çıkar
                    court = result.get('db_source', '') or result.get('daire', 'Bilinmiyor')
                    date = result.get('kararTarihi', '') or result.get('date', '')
                    esas_no = result.get('esasNo', '')
                    karar_no = result.get('kararNo', '')
                    decision_no = f"{esas_no} E., {karar_no} K." if esas_no and karar_no else (esas_no or karar_no or 'Bilinmiyor')
                    
                    content = result.get('content', '') or result.get('snippet', '')
                    # İçeriği kısaltma - tam metni gönder (Plan 5: tam metin)
                    
                    results_text += f"""[Karar {i}]
Mahkeme: {court}
Tarih: {date}
Esas/Karar: {decision_no}
Metin:
"{content}"

"""
                
                # Plan 6: AI ile cevap üret (revize edilmiş prompt)
                with st.spinner("🤖 AI cevap üretiyor..."):
                    try:
                        # Plan 6: Nihai AI Prompt
                        system_prompt = """Sadece aşağıda verilen içtihat metinlerine dayanarak cevap ver.

Aşağıda yer almayan hiçbir bilgiyi, mevzuat bilgisini veya genel hukuk bilgisini kullanma.

Eğer soruya ilişkin açık bir hüküm veya değerlendirme yoksa:
"İncelenen içtihatlarda bu konuda açık bir değerlendirme bulunmamaktadır."
şeklinde cevap ver.

Yorum yapıyorsan bunu açıkça "Yorum:" başlığı altında belirt.

Her cevabın sonunda dayandığın kararları açıkça kaynak göster.

CEVAP FORMATI (ZORUNLU):
Cevap:
...

Yorum:
(Varsa)

Kaynaklar:
- Mahkeme, Tarih, Esas/Karar formatında"""
                        
                        # User prompt'unu hazırla
                        user_prompt = f"""Soru: {prompt}

{results_text}"""
                        
                        answer = chat_completion(
                            messages=[
                                {
                                    'role': 'system',
                                    'content': system_prompt
                                },
                                {
                                    'role': 'user',
                                    'content': user_prompt
                                }
                            ],
                            temperature=0.3,  # Düşük temperature - halüsinasyon koruma (Plan 8)
                            max_tokens=4096
                        )
                        
                        # Plan 8: Halüsinasyon koruma - cevap formatını kontrol et
                        if not answer or len(answer.strip()) < 20:
                            answer = "İncelenen içtihatlarda bu konuda açık bir değerlendirme bulunmamaktadır."
                        elif answer.lower().startswith(('i apologize', 'i cannot', "i'm sorry", 'i am sorry')):
                            answer = "İncelenen içtihatlarda bu konuda açık bir değerlendirme bulunmamaktadır."
                    except Exception as e:
                        st.error(f"❌ AI cevap üretme hatası: {e}")
                        answer = _generate_simple_answer(results)
                
                sources = results[:20]  # Maksimum 20 kaynak (Plan 3)
            
            # Plan 7: Cevap formatını parse et ve göster
            if results:  # Sadece sonuç varsa parse et
                parsed_answer = parse_answer_format(answer)
                
                # Cevap bölümünü göster
                if parsed_answer['answer']:
                    st.markdown("### Cevap:")
                    st.markdown(parsed_answer['answer'])
                
                # Yorum bölümünü göster (varsa)
                if parsed_answer['comment']:
                    st.markdown("### Yorum:")
                    st.markdown(parsed_answer['comment'])
                
                # Kaynaklar bölümünü göster
                if parsed_answer['sources']:
                    st.markdown("### Kaynaklar:")
                    for source in parsed_answer['sources']:
                        st.markdown(f"- {source}")
                elif sources:
                    # Eğer AI kaynak göstermediyse, sonuçlardan oluştur
                    st.markdown("### Kaynaklar:")
                    for source in sources:
                        court = source.get('db_source', '') or source.get('daire', 'Bilinmiyor')
                        date = source.get('kararTarihi', '') or source.get('date', '')
                        esas_no = source.get('esasNo', '')
                        karar_no = source.get('kararNo', '')
                        decision_no = f"{esas_no} E., {karar_no} K." if esas_no and karar_no else (esas_no or karar_no or '')
                        
                        # Kaynak formatını oluştur
                        source_parts = []
                        if court and court != 'Bilinmiyor':
                            source_parts.append(court)
                        if date:
                            source_parts.append(date)
                        if decision_no:
                            source_parts.append(decision_no)
                        
                        # Eğer hiçbir bilgi yoksa, başlığı göster
                        if not source_parts:
                            title = source.get('title', '')
                            if title:
                                source_parts.append(title)
                        
                        # Kaynağı göster
                        if source_parts:
                            st.markdown(f"- {', '.join(source_parts)}")
                        else:
                            # Son çare olarak URL'yi göster
                            url = source.get('url', '')
                            if url:
                                st.markdown(f"- {url}")
            else:
                # Sonuç yoksa direkt cevabı göster
                st.markdown(answer)
            
            # Kaynakları göster (sadece hukuk sorusu için)
            if sources:
                with st.expander("📚 Kaynak Kararlar"):
                    for i, source in enumerate(sources, 1):
                        st.write(f"**{i}. {source.get('title', 'Başlık yok')}**")
                        st.caption(f"Kaynak: {source.get('db_source', 'Bilinmiyor')}")
                        snippet = source.get('snippet', '') or source.get('content', '')
                        if snippet:
                            st.text(snippet[:400] + "..." if len(snippet) > 400 else snippet)
                        
                        # Kaynağı Aç butonu
                        source_key = f"view_source_new_{i}"
                        if source_key not in st.session_state:
                            st.session_state[source_key] = False
                        
                        if st.button(f"📄 Kaynağı Aç", key=f"btn_view_new_{i}"):
                            st.session_state[source_key] = not st.session_state[source_key]
                        
                        # Karar metnini HTML olarak göster
                        if st.session_state[source_key]:
                            full_content = source.get('content', '') or source.get('snippet', '')
                            if full_content:
                                # Veritabanından tam içeriği al
                                url = source.get('url', '')
                                if url and scraper:
                                    try:
                                        decision_data = scraper.get_decision_from_db(url, source)
                                        if decision_data and decision_data.get('content'):
                                            full_content = decision_data['content']
                                    except:
                                        pass
                                
                                html_content = content_to_html(full_content)
                                st.markdown(f'<div style="background-color: #f8f9fa; padding: 1rem; border-radius: 0.5rem; margin-top: 1rem; max-height: 600px; overflow-y: auto;">{html_content}</div>', unsafe_allow_html=True)
                        
                        if i < len(sources):
                            st.divider()
            
            # Mesajı geçmişe ekle
            st.session_state.messages.append({
                "role": "assistant",
                "content": answer,
                "sources": sources if 'sources' in locals() else []
            })

# Sidebar
with st.sidebar:
    st.header("⚙️ Ayarlar")
    
    # Ollama API ayarları
    st.subheader("🔑 Ollama API Ayarları")
    
    # API URL ayarı
    if "ollama_api_url" not in st.session_state:
        st.session_state.ollama_api_url = OLLAMA_API_URL
    
    ollama_url = st.text_input(
        "Ollama Cloud API URL",
        value=st.session_state.ollama_api_url,
        help="Ollama Cloud API URL'si (varsayılan: https://ollama.com)",
        key="ollama_url_input"
    )
    if ollama_url != st.session_state.ollama_api_url:
        st.session_state.ollama_api_url = ollama_url
        os.environ["OLLAMA_API_URL"] = ollama_url
    
    # Mevcut key'i göster (varsa)
    current_key = st.session_state.get("ollama_api_key") or ""
    
    if current_key:
        st.success(f"✅ API Key kayıtlı: {current_key[:20]}...{current_key[-10:]}")
        st.caption("API key dosyaya kaydedildi ve otomatik yükleniyor.")
        
        if st.button("🗑️ API Key'i Sil", use_container_width=True):
            if os.path.exists(API_KEY_FILE):
                os.remove(API_KEY_FILE)
            st.session_state.ollama_api_key = None
            if "OLLAMA_API_KEY" in os.environ:
                del os.environ["OLLAMA_API_KEY"]
            st.success("✅ API Key silindi!")
            st.rerun()
    else:
        st.warning("⚠️ Ollama Cloud için API key gerekli olabilir")
        
        api_key = st.text_input(
            "API Key", 
            type="password", 
            help="Ollama Cloud API key'inizi girin.",
            label_visibility="visible",
            key="api_key_input"
        )
        
        # Kaydet butonu
        if st.button("💾 API Key'i Kaydet", use_container_width=True):
            if api_key and api_key.strip():
                if save_api_key(api_key):
                    st.session_state.ollama_api_key = api_key.strip()
                    st.success("✅ API Key kaydedildi ve dosyaya yazıldı!")
                    st.rerun()
                else:
                    st.error("❌ API Key kaydedilemedi. Dosya yazma izni kontrol edin.")
            else:
                st.error("❌ Lütfen geçerli bir API key girin")
    
    st.divider()
    
    st.markdown("""
    <div class="info-box">
    <h4>📖 Kullanım:</h4>
    <ol>
        <li>Ollama Cloud API URL'sini girin (varsayılan: https://ollama.com)</li>
        <li>API key girin (gerekli)</li>
        <li>Hukuk sorusu sorun</li>
        <li>AI anahtar kelimeleri çıkarır</li>
        <li>Yargıtay kararlarında arama yapılır</li>
        <li>AI sonuçları değerlendirerek cevap verir</li>
    </ol>
    </div>
    """, unsafe_allow_html=True)
    
    st.divider()
    
    st.subheader("🔧 Model Bilgisi")
    
    # Model seçimi
    available_models = [
        "qwen3-coder:480b-cloud",
        "qwen2.5-coder:480b-cloud", 
        "qwen2.5-coder:480b",
        "gpt-oss:120b-cloud",
        "llama3.1:405b-cloud"
    ]
    
    # Mevcut modeli bul
    current_model = st.session_state.get("ollama_model", "qwen3-coder:480b-cloud")
    try:
        default_index = available_models.index(current_model)
    except ValueError:
        default_index = 0
    
    selected_model = st.selectbox(
        "Model Seçin",
        options=available_models,
        index=default_index,
        help="Ollama Cloud'da mevcut modeli seçin"
    )
    
    if selected_model != current_model:
        st.session_state.ollama_model = selected_model
    
    st.info(f"**Seçili Model:** {st.session_state.ollama_model}")
    st.caption("Ollama Cloud Modeli (limitsiz kullanım)")
    
    st.divider()
    
    if st.button("🗑️ Sohbeti Temizle", use_container_width=True):
        st.session_state.messages = []
        st.rerun()
    
    st.divider()
    
    st.markdown("""
    <div class="info-box">
    <h4>ℹ️ Notlar:</h4>
    <ul>
        <li>Ollama Cloud API'si limitsiz ve ücretsiz kullanım sunar</li>
        <li>Qwen3 Coder:480B çok güçlü bir kodlama modelidir</li>
        <li>API key: https://ollama.com adresinden oluşturabilirsiniz</li>
        <li>Cloud model için model adında <code>-cloud</code> suffix'i gerekli</li>
        <li>Arama sonuçları Yargıtay kararlarına dayanmaktadır</li>
        <li>AI cevapları yalnızca bilgilendirme amaçlıdır</li>
    </ul>
    </div>
    """, unsafe_allow_html=True)

