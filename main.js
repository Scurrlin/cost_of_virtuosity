// Focus boxes are for the Tab key: a click or tap hides them, Tab brings them back (see data-pointer in styles.css).
window.addEventListener('pointerdown', () => { document.documentElement.dataset.pointer = ''; }, true);
window.addEventListener('keydown', (event) => {
    if (event.key === 'Tab' && !event.ctrlKey && !event.metaKey) delete document.documentElement.dataset.pointer;
}, true);

// Tablets and phones, either way up, show the SVGs. Loading Tableau on a phone crashes the page.
// Keep in step with the matching media query in styles.css.
const staticCharts = window.matchMedia('(max-width: 900px), (max-height: 500px) and (orientation: landscape)');

function initThemeToggle() {
    var toggle = document.getElementById('theme-toggle');
    if (!toggle) return;

    // Light mode is intentionally the default on every page load.
    document.documentElement.removeAttribute('data-theme');

    function updateToggle(isDark) {
        toggle.setAttribute('aria-pressed', String(isDark));
        toggle.setAttribute('aria-label', isDark ? 'Switch to light mode' : 'Switch to dark mode');
    }

    updateToggle(false);

    toggle.addEventListener('click', function() {
        var isDark = document.documentElement.getAttribute('data-theme') === 'dark';

        if (isDark) {
            document.documentElement.removeAttribute('data-theme');
        } else {
            document.documentElement.setAttribute('data-theme', 'dark');
        }

        updateToggle(!isDark);
    });
}

function initTableauViz(vizId) {
    if (staticCharts.matches) return;

    var divElement = document.getElementById(vizId);
    if (!divElement) return;

    var vizElement = divElement.getElementsByTagName('object')[0];
    if (!vizElement) return;

    vizElement.style.width = '800px';
    vizElement.style.height = vizHeights[vizId] || '627px';
    vizElement.className = 'tableauViz';

    var scriptElement = document.createElement('script');
    scriptElement.src = 'https://public.tableau.com/javascripts/api/viz_v1.js';
    vizElement.parentNode.insertBefore(scriptElement, vizElement);

}

const dashboardIds = [
    'viz1757276102353',  // Acceptance Rates
    'viz1757276138501',  // Retention Rates
    'viz1757276208403',  // Graduation Rates
    'viz1760800365068',  // Acceptance Rates 2022
    'viz1760800437240',  // Retention Rates 2022
    'viz1760800715935',  // Graduation Rates 2022
    'viz1757276451152',  // Tuition w/o Curtis
    'viz1757276474042',  // Tuition (All institutions)
    'viz1757276493141',  // Average Net Price
    'viz1760800044820',  // Tuition Cost 2022
    'viz1760799814627',  // Average Net Price 2022
    'viz1757276660099',  // Enrollment w/o Berklee
    'viz1757276680506',  // Enrollment (All institutions)
    'viz1757282252334',  // Total Enrollment 2022
    'viz1798403325170',  // Master Dashboard
];  

// Every other viz is 627px tall (see --viz-height in index.html for the space it holds)
const vizHeights = {
    'viz1798403325170': '2109px',  // Master Dashboard
};

function initAllTableauViz() {
    if (staticCharts.matches) return;

    var observer = new IntersectionObserver(function(entries) {
        entries.forEach(function(entry) {
            if (entry.isIntersecting) {
                initTableauViz(entry.target.id);
                observer.unobserve(entry.target);
            }
        });
    }, { rootMargin: '1500px' });

    for (var i = 0; i < dashboardIds.length; i++) {
        var el = document.getElementById(dashboardIds[i]);
        if (el) observer.observe(el);
    }
}

function copyCode(button, codeId) {
    const codeElement = document.getElementById(codeId);
    if (codeElement) {
        const code = codeElement.textContent;
        
        navigator.clipboard.writeText(code).then(function() {
            const originalText = button.innerHTML;
            button.innerHTML = 'Copied!';
            button.classList.add('copied');
            
            setTimeout(function() {
                button.innerHTML = originalText;
                button.classList.remove('copied');
            }, 2000);
        }).catch(function(err) {
            console.error('Failed to copy text: ', err);
            const textArea = document.createElement('textarea');
            textArea.value = code;
            document.body.appendChild(textArea);
            textArea.select();
            document.execCommand('copy');
            document.body.removeChild(textArea);
            
            const originalText = button.innerHTML;
            button.innerHTML = 'Copied!';
            button.classList.add('copied');
            
            setTimeout(function() {
                button.innerHTML = originalText;
                button.classList.remove('copied');
            }, 2000);
        });
    }
}

document.addEventListener('DOMContentLoaded', function() {
    initThemeToggle();
    initAllTableauViz();
});
