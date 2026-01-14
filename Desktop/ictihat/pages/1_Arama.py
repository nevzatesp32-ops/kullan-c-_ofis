"""
Manuel Arama Sayfası
Yargıtay kararları ve mevzuat için manuel arama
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

import streamlit as st
import streamlit.components.v1 as components
from adalet import YargitayScraperSQLite
import time
import html as html_module

# Sayfa ayarları
st.set_page_config(
    page_title="Manuel Arama",
    page_icon="🔍",
    layout="wide",
    initial_sidebar_state="expanded"
)

# JavaScript ile konsol uyarılarını filtrele
st.markdown("""
<script>
// Konsol uyarılarını filtrele
(function() {
    const originalWarn = console.warn;
    const originalError = console.error;
    
    console.warn = function(...args) {
        const message = args.join(' ');
        // Streamlit'in zararsız uyarılarını filtrele
        if (message.includes('Unrecognized feature:') || 
            message.includes('allow-scripts and allow-same-origin') ||
            message.includes('index.3bHSf9gi.js')) {
            return; // Bu uyarıları gösterme
        }
        originalWarn.apply(console, args);
    };
    
    console.error = function(...args) {
        const message = args.join(' ');
        // Streamlit'in zararsız hatalarını filtrele
        if (message.includes('Unrecognized feature:') || 
            message.includes('allow-scripts and allow-same-origin') ||
            message.includes('index.3bHSf9gi.js')) {
            return; // Bu hataları gösterme
        }
        originalError.apply(console, args);
    };
})();
</script>
""", unsafe_allow_html=True)

# CSS stilleri
st.markdown("""
<style>
    .main-header {
        text-align: center;
        padding: 2rem 0;
        border-bottom: 2px solid #e0e0e0;
        margin-bottom: 2rem;
    }
    .search-result-card {
        padding: 1rem;
        border-radius: 0.5rem;
        background-color: #f8f9fa;
        margin: 1rem 0;
        border-left: 4px solid #1f77b4;
    }
    .result-title {
        font-size: 1.1rem;
        font-weight: bold;
        color: #1f77b4;
        margin-bottom: 0.5rem;
    }
    .result-meta {
        font-size: 0.9rem;
        color: #666;
        margin-bottom: 0.5rem;
    }
    .result-content {
        margin-top: 0.5rem;
        color: #333;
    }
    /* Modal stilleri */
    .modal {
        display: none;
        position: fixed;
        z-index: 1000;
        left: 0;
        top: 0;
        width: 100%;
        height: 100%;
        overflow: auto;
        background-color: rgba(0,0,0,0.5);
    }
    .modal-content {
        background-color: #fefefe;
        margin: 2% auto;
        padding: 20px;
        border: 1px solid #888;
        width: 90%;
        max-width: 1200px;
        max-height: 90vh;
        overflow-y: auto;
        border-radius: 8px;
        box-shadow: 0 4px 6px rgba(0,0,0,0.1);
    }
    .modal-header {
        display: flex;
        justify-content: space-between;
        align-items: center;
        margin-bottom: 20px;
        padding-bottom: 10px;
        border-bottom: 2px solid #e0e0e0;
    }
    .modal-title {
        font-size: 1.5rem;
        font-weight: bold;
        color: #1f77b4;
    }
    .close {
        color: #aaa;
        font-size: 28px;
        font-weight: bold;
        cursor: pointer;
    }
    .close:hover,
    .close:focus {
        color: #000;
    }
    .modal-body {
        line-height: 1.6;
        color: #333;
    }
    .modal-body h1, .modal-body h2, .modal-body h3 {
        color: #1f77b4;
        margin-top: 1.5em;
        margin-bottom: 0.5em;
    }
    .modal-body p {
        margin-bottom: 1em;
        text-align: justify;
    }
    .modal-body ul, .modal-body ol {
        margin-left: 2em;
        margin-bottom: 1em;
    }
    .modal-body li {
        margin-bottom: 0.5em;
    }
    /* HTML içerik stilleri */
    .detail-content {
        font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
        line-height: 1.8;
        color: #333;
    }
    .detail-content h1, .detail-content h2, .detail-content h3 {
        color: #1f77b4;
        margin-top: 1.5em;
        margin-bottom: 0.5em;
        font-weight: bold;
    }
    .detail-content p {
        margin-bottom: 1em;
        text-align: justify;
    }
    .detail-content ul, .detail-content ol {
        margin-left: 2em;
        margin-bottom: 1em;
    }
    .detail-content li {
        margin-bottom: 0.5em;
    }
    .detail-content table {
        border-collapse: collapse;
        width: 100%;
        margin: 1em 0;
    }
    .detail-content table td, .detail-content table th {
        border: 1px solid #ddd;
        padding: 8px;
        text-align: left;
    }
    .detail-content table th {
        background-color: #1f77b4;
        color: white;
    }
    /* Modal içerik stilleri */
    .modal-body-content {
        font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
        line-height: 1.8;
        color: #333;
    }
    .modal-body-content h1, .modal-body-content h2, .modal-body-content h3, .modal-body-content h4 {
        color: #1f77b4;
        margin-top: 1.5em;
        margin-bottom: 0.5em;
        font-weight: bold;
    }
    .modal-body-content p {
        margin-bottom: 1em;
        text-align: justify;
    }
    .modal-body-content ul, .modal-body-content ol {
        margin-left: 2em;
        margin-bottom: 1em;
    }
    .modal-body-content li {
        margin-bottom: 0.5em;
    }
    .modal-body-content table {
        border-collapse: collapse;
        width: 100%;
        margin: 1em 0;
    }
    .modal-body-content table td, .modal-body-content table th {
        border: 1px solid #ddd;
        padding: 8px;
        text-align: left;
    }
    .modal-body-content table th {
        background-color: #1f77b4;
        color: white;
    }
    .modal-body-content font {
        display: block;
        margin-bottom: 0.5em;
    }
    .modal-body-content b, .modal-body-content strong {
        font-weight: bold;
    }
</style>
""", unsafe_allow_html=True)

# Başlık
st.markdown('<div class="main-header"><h1>🔍 Manuel Arama</h1><p>Yargıtay kararları ve mevzuat için detaylı arama</p></div>', unsafe_allow_html=True)

# Scraper'ı başlat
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

if scraper is None:
    st.error("❌ Scraper başlatılamadı. Lütfen adalet.py dosyasını kontrol edin.")
    st.stop()

# Arama tipi seçimi
search_type = st.radio(
    "Arama Tipi Seçin:",
    ["Yargıtay Kararları", "Mevzuat", "Her İkisi"],
    horizontal=True,
    help="Yargıtay kararlarında, mevzuatta veya her ikisinde arama yapabilirsiniz."
)

st.divider()

# Arama formu
col1, col2 = st.columns([3, 1])

with col1:
    search_query = st.text_input(
        "Arama Kelimesi",
        placeholder="Örn: tazminat, boşanma, miras...",
        help="Aramak istediğiniz kelime veya kelime öbeğini girin"
    )

with col2:
    page_size = st.number_input(
        "Sayfa Boyutu (Maksimum 20)",
        min_value=1,
        max_value=20,
        value=20,
        step=1,
        help="API limiti: Maksimum 20 kayıt"
    )

# Arama butonu
search_button = st.button("🔍 Ara", type="primary", use_container_width=True)

# Arama sonuçları için session state
if "search_results" not in st.session_state:
    st.session_state.search_results = []
if "search_query_history" not in st.session_state:
    st.session_state.search_query_history = ""
if "current_page" not in st.session_state:
    st.session_state.current_page = 1

# Arama yapıldığında
if search_button and search_query:
    st.session_state.search_query_history = search_query
    st.session_state.current_page = 1
    st.session_state.search_results = []
    
    # Arama yap
    with st.spinner("🔍 Arama yapılıyor..."):
        all_results = []
        
        # Yargıtay araması
        if search_type in ["Yargıtay Kararları", "Her İkisi"]:
            try:
                json_response = scraper.get_search_results(
                    query=search_query,
                    page=1,
                    page_size=page_size
                )
                
                if json_response:
                    parsed_results, total_count, filtered_count = scraper.parse_results(json_response)
                    
                    for result in parsed_results:
                        all_results.append({
                            'type': 'Yargıtay',
                            'title': result.get('title', 'Başlık yok'),
                            'url': result.get('url', ''),
                            'daire': result.get('daire', 'Bilinmiyor'),
                            'esasNo': result.get('esasNo', ''),
                            'kararNo': result.get('kararNo', ''),
                            'kararTarihi': result.get('kararTarihi', ''),
                            'abstract': result.get('abstract', ''),
                            'id': result.get('id', '')
                        })
            except Exception as e:
                st.warning(f"⚠️ Yargıtay araması hatası: {e}")
        
        # Mevzuat araması
        if search_type in ["Mevzuat", "Her İkisi"]:
            try:
                json_response = scraper.get_mevzuat_search_results(
                    query=search_query,
                    page=1,
                    page_size=page_size
                )
                
                if json_response:
                    parsed_results, total_count, filtered_count = scraper.parse_mevzuat_results(json_response)
                    
                    for result in parsed_results:
                        all_results.append({
                            'type': 'Mevzuat',
                            'title': result.get('title', 'Başlık yok'),
                            'url': result.get('url', ''),
                            'mevzuatAdi': result.get('mevzuatAdi', ''),
                            'mevzuatNo': result.get('mevzuatNo', ''),
                            'mevzuatTur': result.get('mevzuatTur', ''),
                            'resmiGazeteTarihi': result.get('resmiGazeteTarihi', ''),
                            'resmiGazeteSayisi': result.get('resmiGazeteSayisi', ''),
                            'abstract': result.get('abstract', ''),
                            'id': result.get('id', '')
                        })
            except Exception as e:
                st.warning(f"⚠️ Mevzuat araması hatası: {e}")
        
        st.session_state.search_results = all_results

# Detay görünümü kontrolü
if 'viewing_detail' in st.session_state and st.session_state.viewing_detail:
    detail_data = st.session_state.viewing_detail
    
    # Geri butonu
    if st.button("← Geri", key="back_button"):
        st.session_state.viewing_detail = None
        st.rerun()
    
    st.divider()
    
    # Detay başlığı
    st.markdown(f"## {detail_data['title']}")
    st.divider()
    
    # HTML içeriğini göster (script'teki gibi direkt göster)
    content_html = detail_data.get('content_html', '')
    content_text = detail_data.get('content', '')
    
    if content_html:
        # HTML içeriği varsa direkt göster (script'teki gibi)
        st.markdown(content_html, unsafe_allow_html=True)
    elif content_text:
        # HTML yoksa metin içeriğini göster
        st.markdown(content_text)
    else:
        st.info("İçerik bulunamadı.")
    
    st.divider()
    if st.button("← Geri", key="back_button_bottom"):
        st.session_state.viewing_detail = None
        st.rerun()
    
    st.stop()

# Sonuçları göster
if st.session_state.search_results:
    st.success(f"✅ **{len(st.session_state.search_results)} sonuç bulundu**")
    st.divider()
    
    # Sonuçları göster
    for i, result in enumerate(st.session_state.search_results, 1):
        with st.container():
            st.markdown(f'<div class="search-result-card">', unsafe_allow_html=True)
            
            # Başlık
            result_type_emoji = "⚖️" if result['type'] == 'Yargıtay' else "📜"
            st.markdown(f'<div class="result-title">{result_type_emoji} {result["title"]}</div>', unsafe_allow_html=True)
            
            # Meta bilgiler
            if result['type'] == 'Yargıtay':
                meta_info = f"**Daire:** {result.get('daire', 'Bilinmiyor')} | "
                if result.get('esasNo'):
                    meta_info += f"**Esas No:** {result.get('esasNo')} | "
                if result.get('kararNo'):
                    meta_info += f"**Karar No:** {result.get('kararNo')} | "
                if result.get('kararTarihi'):
                    meta_info += f"**Tarih:** {result.get('kararTarihi')}"
            else:
                meta_info = f"**Tür:** {result.get('mevzuatTur', 'Bilinmiyor')} | "
                if result.get('mevzuatNo'):
                    meta_info += f"**Mevzuat No:** {result.get('mevzuatNo')} | "
                if result.get('resmiGazeteTarihi'):
                    meta_info += f"**RG Tarihi:** {result.get('resmiGazeteTarihi')} | "
                if result.get('resmiGazeteSayisi'):
                    meta_info += f"**RG Sayısı:** {result.get('resmiGazeteSayisi')}"
            
            st.markdown(f'<div class="result-meta">{meta_info}</div>', unsafe_allow_html=True)
            
            # Abstract/İçerik
            abstract = result.get('abstract', '')
            if abstract:
                st.markdown(f'<div class="result-content">{abstract[:300]}{"..." if len(abstract) > 300 else ""}</div>', unsafe_allow_html=True)
            
            # Detay butonu
            detail_type = "Karar" if result['type'] == 'Yargıtay' else "Mevzuat"
            detail_key = f"detail_{i}"
            
            col_btn1, col_btn2 = st.columns([1, 4])
            with col_btn1:
                if st.button(f"📄 {detail_type} Detayı", key=f"btn_{i}", use_container_width=True):
                    # Detayı yükle ve göster
                    with st.spinner("Detay yükleniyor..."):
                        if result['type'] == 'Yargıtay':
                            detail = scraper.get_decision_detail(result.get('url', ''))
                        else:
                            detail = scraper.get_mevzuat_detail(result.get('id', ''))
                        
                        if detail:
                            # Session state'e kaydet
                            st.session_state.viewing_detail = {
                                'title': result['title'],
                                'content_html': detail.get('content_html', '') or detail.get('content', ''),
                                'content': detail.get('content', '')
                            }
                            st.rerun()
                        else:
                            st.error("Detay yüklenemedi.")
            
            
            st.markdown('</div>', unsafe_allow_html=True)
            st.divider()
    
    # Sayfalama (gelecekte eklenebilir)
    # st.caption(f"Sayfa {st.session_state.current_page}")

else:
    if st.session_state.search_query_history:
        st.info("💡 Arama sonucu bulunamadı. Farklı kelimelerle tekrar deneyin.")
    else:
        st.info("💡 Yukarıdaki arama kutusuna kelime girip arama yapabilirsiniz.")

# Sidebar - Arama geçmişi ve filtreler
with st.sidebar:
    st.header("🔍 Arama Ayarları")
    
    st.subheader("📊 Son Arama")
    if st.session_state.search_query_history:
        st.write(f"**Sorgu:** {st.session_state.search_query_history}")
        st.write(f"**Sonuç Sayısı:** {len(st.session_state.search_results)}")
    
    st.divider()
    
    st.subheader("ℹ️ Bilgi")
    st.markdown("""
    **Kullanım:**
    - Arama tipini seçin (Yargıtay, Mevzuat veya Her İkisi)
    - Arama kelimesini girin
    - Sonuç sayısını ayarlayın
    - Ara butonuna tıklayın
    
    **Özellikler:**
    - Yargıtay kararlarında arama
    - Mevzuat araması
    - Detaylı sonuç görüntüleme
    - Orijinal sayfaya link
    """)
    
    st.divider()
    
    if st.button("🗑️ Sonuçları Temizle", use_container_width=True):
        st.session_state.search_results = []
        st.session_state.search_query_history = ""
        st.session_state.current_page = 1
        st.rerun()

