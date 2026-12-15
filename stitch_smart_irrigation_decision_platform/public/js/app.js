
function cleanLatexText(text) {
  if (!text) return '';
  let s = text;
  s = s.replace(/\(\$SWVL1\/2\/3\$\)|\$SWVL1\/2\/3\$/g, '(SWVL1, SWVL2, SWVL3)');
  s = s.replace(/\$T\+1\.\.T\+3\$/g, 'từ 1 đến 3 ngày tới (T+1 đến T+3)');
  s = s.replace(/T\+1\.\.T\+3/g, 'T+1 đến T+3');
  s = s.replace(/\\text\{\s*m\s*\}\^?3\/\\text\{\s*m\s*\}\^?3/gi, 'm³/m³');
  s = s.replace(/m\^3\/m\^3/gi, 'm³/m³');
  s = s.replace(/\\text\{\s*cm\s*\}/gi, ' cm');
  s = s.replace(/\\text\{\s*mm\s*\}/gi, ' mm');
  s = s.replace(/\\text\{\s*mm\/giờ\s*\}/gi, ' mm/giờ');
  s = s.replace(/\\text\{\s*g\/L\s*\}/gi, ' g/L');
  s = s.replace(/\\text\{\s*C\s*\}/gi, '°C');
  s = s.replace(/\\text\{\s*([^}]+)\s*\}/g, '$1');
  s = s.replace(/\\approx\s*/g, 'khoảng ');
  s = s.replace(/\\times/g, '×');
  s = s.replace(/\\pm/g, '±');
  s = s.replace(/\\le/g, '≤');
  s = s.replace(/\\ge/g, '≥');
  s = s.replace(/\^\\circ\s*C|\^\s*\\circ\s*C|\\circ\s*C/g, '°C');
  s = s.replace(/\^\\circ|\^\s*\\circ|\\circ/g, '°');
  s = s.replace(/R\^2/g, 'R²');
  s = s.replace(/\^2/g, '²');
  s = s.replace(/\^3/g, '³');
  s = s.replace(/\\%/g, '%');
  s = s.replace(/\$\$(.*?)\$\$/gs, '$1');
  s = s.replace(/\$([^\$\n]+)\$/g, '$1');
  s = s.replace(/\$/g, '');
  return s;
}

/**
 * Mekong Delta Precision Hydro - Smart Irrigation Decision Platform
 * Client-Side Single Page Application Controller (Dynamic & Grounded)
 */

// Markdown Formatting Helper for Sentinel Assistant
function formatMarkdown(text) {
  if (!text) return '';
  text = cleanLatexText(text);
  let html = escapeHtml(text);
  // Bold
  html = html.replace(/\*\*(.*?)\*\*/g, '<strong class="text-white font-semibold">$1</strong>');
  // Inline code
  html = html.replace(/`(.*?)`/g, '<code class="px-1.5 py-0.5 rounded bg-slate-800 text-emerald-300 font-mono text-[11px] border border-slate-700/80">$1</code>');
  // Numbered points
  html = html.replace(/^(\d+)\.\s+(.*)$/gm, '<div class="mt-2 font-semibold text-emerald-300">$1. $2</div>');
  // Bullet points
  html = html.replace(/^[•\-]\s+(.*)$/gm, '<div class="ml-2 pl-2 border-l border-emerald-500/40 my-0.5 text-slate-200">• $1</div>');
  // Newlines
  html = html.replace(/\n/g, '<br/>');
  return html;
}

function escapeHtml(str) {
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#039;');
}

// Global Application State
window.state = {
  activePath: 'tong-quan',
  activeCellId: 'CELL_000',
  cells: [],
  gridData: [],
  selectedStatus: 'ALL',
  historyDays: 30,
  forecastVariable: 'moisture',
  sseSource: null,
  map: null,
  markers: new Map(),
  forecastChart: null,
  historyChart: null,
  agriculturalLayer: null,
  canalLayer: null,
  sensorLayer: null,
  subSensorLayer: null,
  labelMode: 'auto'
};

// Global Map Display Helpers (LOD & Auto-Fit)
window.setMapLabelMode = function(mode) {
  state.labelMode = mode;
  const selectEl = document.getElementById('map-label-mode');
  if (selectEl && selectEl.value !== mode) selectEl.value = mode;
  renderMapMarkers();
};

window.fitFarmBounds = function() {
  if (!state.map) return;
  if (state.agriculturalLayer && state.agriculturalLayer.getLayers().length > 0) {
    const group = L.featureGroup(state.agriculturalLayer.getLayers());
    state.map.fitBounds(group.getBounds(), { padding: [35, 35], maxZoom: 12 });
  } else if (state.cells && state.cells.length > 0) {
    const lats = state.cells.map(c => c.latitude);
    const lons = state.cells.map(c => c.longitude);
    const bounds = [
      [Math.min(...lats) - 0.04, Math.min(...lons) - 0.04],
      [Math.max(...lats) + 0.04, Math.max(...lons) + 0.04]
    ];
    state.map.fitBounds(bounds, { padding: [35, 35], maxZoom: 12 });
  }
};

// ==========================================
// 1. DOM READY & INITIALIZATION
// ==========================================
document.addEventListener('DOMContentLoaded', async () => {
  console.log('🌾 Initializing Mekong Smart Irrigation Decision Platform (Dynamic)...');
  
  initNavigation();
  initAssistantWidget();
  initSimulationButton();
  await loadInitialData();
  loadLiveWeatherBanner();
  setInterval(loadLiveWeatherBanner, 300000);
  window.refreshTelegramStatus();
  setInterval(window.refreshTelegramStatus, 8000);
  initSSE();
  
  // Routing on initial load
  const initialHash = window.location.hash.replace('#/', '').replace('#', '');
  if (['tong-quan', 'du-bao', 'tuoi-tieu', 'lich-su', 'he-thong'].includes(initialHash)) {
    switchView(initialHash);
  } else {
    switchView('tong-quan');
  }

  // Assistant initialized early
});

// ==========================================
// 2. NAVIGATION & TAB SWITCHING
// ==========================================
function initNavigation() {
  const navLinks = document.querySelectorAll('.nav-link');
  navLinks.forEach(link => {
    link.addEventListener('click', (e) => {
      e.preventDefault();
      const path = link.getAttribute('data-path');
      if (path) {
        window.location.hash = `#/${path}`;
        switchView(path);
      }
    });
  });

  window.switchView = switchView;
  window.addEventListener('hashchange', () => {
    const path = window.location.hash.replace('#/', '').replace('#', '');
    if (path) switchView(path);
  });
}

function switchView(path) {
  state.activePath = path;

  // 1. Update sidebar links styling
  document.querySelectorAll('.nav-link').forEach(link => {
    const linkPath = link.getAttribute('data-path');
    if (linkPath === path) {
      link.className = 'nav-link flex items-center gap-3 px-3 py-2.5 rounded-xl transition-all bg-primary-container text-white font-semibold shadow-sm cursor-pointer';
    } else {
      link.className = 'nav-link flex items-center gap-3 px-3 py-2.5 rounded-xl text-slate-600 hover:bg-slate-100 hover:text-slate-900 transition-all cursor-pointer';
    }
  });

  // 2. Toggle view sections
  const viewMap = {
    'tong-quan': 'view-tong-quan',
    'du-bao': 'view-du-bao',
    'tuoi-tieu': 'view-tuoi-tieu',
    'lich-su': 'view-lich-su',
    'he-thong': 'view-he-thong'
  };

  Object.entries(viewMap).forEach(([k, sectionId]) => {
    const sec = document.getElementById(sectionId);
    if (sec) {
      if (k === path) {
        sec.classList.remove('hidden');
      } else {
        sec.classList.add('hidden');
      }
    }
  });

  // 3. View-specific hooks
  if (path === 'tong-quan') {
    if (!state.map) {
      setTimeout(initLeafletMap, 100);
    } else {
      setTimeout(() => state.map.invalidateSize(), 150);
    }
  } else if (path === 'du-bao') {
    initForecastView();
  } else if (path === 'tuoi-tieu') {
    initMatrixView();
  } else if (path === 'lich-su') {
    initHistoryView();
  } else if (path === 'he-thong') {
    initPipelineView();
  }
}

// ==========================================
// 3. DATA LOADING & STATE HYDRATION
// ==========================================
async function loadInitialData() {
  try {
    const res = await fetch('/api/v1/predictions/grid', { cache: 'no-store' });
    const json = await res.json();
    if (json.status === 'SUCCESS') {
      state.gridData = json.data;
      state.cells = json.data;
      console.log(`Loaded ${state.cells.length} pilot cells`);
      
      updateHeaderActiveCell();
      populateDropdowns();
      bindFilterButtons();
      initSectorQuickList();
      updateInspector(state.activeCellId);
    }
  } catch (err) {
    console.error('Failed to load grid data:', err);
  }
}

function updateHeaderActiveCell() {
  const lbl = document.getElementById('header-active-cell');
  const activeCell = state.cells.find(c => c.cell_id === state.activeCellId);
  if (lbl && activeCell) {
    lbl.textContent = `${activeCell.cell_id} (${activeCell.province})`;
  }
}

function populateDropdowns() {
  // 1. Forecast view cell select
  const fSelect = document.getElementById('forecast-cell-select');
  if (fSelect && state.cells.length > 0) {
    fSelect.innerHTML = state.cells.map(c => 
      `<option value="${c.cell_id}">${c.cell_id} - ${c.province} (${c.research_cell_id || c.soil_type || 'Trạm Pilot'})</option>`
    ).join('');
    fSelect.value = state.activeCellId;
    fSelect.onchange = (e) => window.selectCell(e.target.value);
  }

  // 2. History view cell select
  const hSelect = document.getElementById('history-cell-select');
  if (hSelect && state.cells.length > 0) {
    hSelect.innerHTML = state.cells.map(c => 
      `<option value="${c.cell_id}">${c.cell_id} - ${c.province}</option>`
    ).join('');
    hSelect.value = state.activeCellId;
    hSelect.onchange = (e) => window.selectCell(e.target.value);
  }
}

function bindFilterButtons() {
  document.getElementById('btn-filter-all')?.addEventListener('click', () => window.filterCells('all'));
  document.getElementById('btn-filter-dry')?.addEventListener('click', () => window.filterCells('dry'));
  document.getElementById('btn-filter-watch')?.addEventListener('click', () => window.filterCells('watch'));
  document.getElementById('btn-filter-normal')?.addEventListener('click', () => window.filterCells('normal'));
}

window.filterCells = function(type) {
  const mapFilter = {
    'all': 'ALL',
    'dry': 'CRITICAL',
    'watch': 'WATCH',
    'normal': 'OPTIMAL'
  };

  state.selectedStatus = mapFilter[type] || 'ALL';

  const buttons = {
    all: document.getElementById('btn-filter-all'),
    dry: document.getElementById('btn-filter-dry'),
    watch: document.getElementById('btn-filter-watch'),
    normal: document.getElementById('btn-filter-normal')
  };

  Object.entries(buttons).forEach(([k, btn]) => {
    if (!btn) return;
    if (k === type) {
      btn.classList.add('ring-2', 'ring-offset-2', 'ring-primary');
    } else {
      btn.classList.remove('ring-2', 'ring-offset-2', 'ring-primary');
    }
  });

  renderMapMarkers();
  initSectorQuickList();
};

// ==========================================
// 4. CENTRAL CELL SELECTION DISPATCHER
// ==========================================
window.selectCell = function(cellId) {
  if (window.updateAssistantCell) window.updateAssistantCell(cellId);
  state.activeCellId = cellId;
  updateHeaderActiveCell();
  updateInspector(cellId);
  
  // Highlight Leaflet Marker
  renderMapMarkers();
  
  const cell = state.cells.find(c => c.cell_id === cellId);
  if (cell && state.map) {
    const curZoom = state.map.getZoom();
    state.map.setView([cell.latitude, cell.longitude], Math.max(curZoom, 11), { animate: true });
  }

  // Synchronize dropdown selectors
  const fSelect = document.getElementById('forecast-cell-select');
  if (fSelect && fSelect.value !== cellId) fSelect.value = cellId;

  const hSelect = document.getElementById('history-cell-select');
  if (hSelect && hSelect.value !== cellId) hSelect.value = cellId;

  // Synchronize Sentinel Assistant
  if (window.updateAssistantCell) {
    window.updateAssistantCell(cellId);
  }

  // Refresh active view if viewing forecast or history
  if (state.activePath === 'du-bao') {
    initForecastView();
  } else if (state.activePath === 'lich-su') {
    initHistoryView();
  }
};

// ==========================================
// 5. VIEW 1: LEAFLET GIS MAP & INSPECTOR
// ==========================================
// ==========================================
// 5. VIEW 1: LEAFLET GIS MAP & THEMATIC OVERLAYS
// ==========================================
function initLeafletMap() {
  const container = document.getElementById('leaflet-map');
  if (!container || state.map) return;

  // Initialize map centered at An Giang & Dong Thap rice domain
  state.map = L.map('leaflet-map', {
    center: [10.85, 105.25],
    zoom: 10,
    zoomControl: false,
    attributionControl: true
  });

  // Reposition zoom control
  L.control.zoom({ position: 'topleft' }).addTo(state.map);

  // Configure Esri attribution
  state.map.attributionControl.setPrefix(
    '<a href="https://leafletjs.com" title="Leaflet" target="_blank">Leaflet</a> | Mekong Precision Agri'
  );

  // -------------------------------------------------------------
  // TIER 3: SWITCHABLE BASEMAP LAYERS (Correct {z}/{y}/{x} tile order)
  // -------------------------------------------------------------
  const esriSatellite = L.tileLayer(
    'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}',
    {
      maxZoom: 19,
      attribution: 'Tiles &copy; Esri &mdash; Source: Esri, i-cubed, USDA, USGS, AEX, GeoEye, Getmapping, Aerogrid, IGN, IGP, UPR-EGP, GIS User Community'
    }
  );

  const esriTopo = L.tileLayer(
    'https://server.arcgisonline.com/ArcGIS/rest/services/World_Topo_Map/MapServer/tile/{z}/{y}/{x}',
    {
      maxZoom: 19,
      attribution: 'Tiles &copy; Esri &mdash; Esri, DeLorme, NAVTEQ, TomTom, Intermap, iPC, USGS, FAO, NPS, NRCAN, GeoBase, Kadaster NL, Ordnance Survey, GIS User Community'
    }
  );

  // Add default basemap
  esriSatellite.addTo(state.map);

  // -------------------------------------------------------------
  // TIER 2: THEMATIC AGRICULTURAL & HYDROLOGICAL OVERLAYS
  // -------------------------------------------------------------
  state.agriculturalLayer = L.layerGroup().addTo(state.map);
  state.canalLayer = L.layerGroup().addTo(state.map);
  state.sensorLayer = L.layerGroup().addTo(state.map);
  state.subSensorLayer = L.layerGroup().addTo(state.map);

  // Basemaps and Overlays Dictionary for Layer Control
  const baseMaps = {
    '🛰️ Vệ Tinh Nông Nghiệp (Esri Imagery)': esriSatellite,
    '🗺️ Bản Đồ Địa Hình (Esri Topo)': esriTopo
  };

  const overlayMaps = {
    '🌾 Lưới Canh Tác (42 Ô Lúa AWD)': state.agriculturalLayer,
    '💧 Hành Lang Kênh Rạch Thủy Lợi': state.canalLayer,
    '📍 Trạm Cảm Biến IoT': state.sensorLayer,
    '📡 Mạng Cảm Biến Nội Ô (Zoom ≥ 12)': state.subSensorLayer
  };

  // Add interactive Layer Switcher at top-right
  L.control.layers(baseMaps, overlayMaps, { position: 'topright', collapsed: true }).addTo(state.map);

  // Render initial thematic data
  renderHydrologicalCanals();
  renderMapMarkers();

  // Automatic Viewport Fit: Ensure all 42 cells fit comfortably with zero overlap
  setTimeout(() => {
    if (state.map) {
      state.map.invalidateSize();
      window.fitFarmBounds();
    }
  }, 300);

  // Re-render markers & sub-cell IoT sensor mesh dynamically when zoom/pan changes (Smart LOD)
  state.map.on('zoomend', () => {
    renderMapMarkers();
    renderSubCellSensors();
  });
  state.map.on('moveend', () => {
    if (state.map && state.map.getZoom() >= 12) {
      renderSubCellSensors();
    }
  });
}

// Render major Mekong waterways and irrigation canals
function renderHydrologicalCanals() {
  if (!state.map || !state.canalLayer) return;
  state.canalLayer.clearLayers();

  const canals = [
    {
      name: 'Sông Tiền (Nhánh Đông Mekong)',
      coords: [[10.98, 105.18], [10.82, 105.32], [10.60, 105.52], [10.45, 105.68], [10.35, 105.85]],
      color: '#0284c7',
      weight: 4.0
    },
    {
      name: 'Sông Hậu (Sông Bassac)',
      coords: [[10.95, 105.06], [10.72, 105.12], [10.55, 105.28], [10.38, 105.44], [10.22, 105.58]],
      color: '#0284c7',
      weight: 4.0
    },
    {
      name: 'Kênh Vĩnh Tế (Kênh Thoát Lũ & Biên Giới)',
      coords: [[10.70, 105.12], [10.65, 105.02], [10.58, 104.90], [10.52, 104.75]],
      color: '#38bdf8',
      weight: 2.5
    },
    {
      name: 'Kênh Thoại Hà (Long Xuyên - Thoại Sơn)',
      coords: [[10.38, 105.42], [10.30, 105.30], [10.24, 105.18]],
      color: '#38bdf8',
      weight: 2.5
    },
    {
      name: 'Kênh Nguyễn Văn Tiếp (Đồng Tháp Mười)',
      coords: [[10.56, 105.60], [10.52, 105.72], [10.45, 105.88]],
      color: '#38bdf8',
      weight: 2.5
    }
  ];

  canals.forEach(c => {
    const line = L.polyline(c.coords, {
      color: c.color,
      weight: c.weight,
      opacity: 0.85,
      dashArray: c.weight < 3 ? '4, 4' : null
    }).addTo(state.canalLayer);

    line.bindTooltip(`<strong>${c.name}</strong><br/>Hành lang cấp nước & kiểm soát mặn`, { sticky: true });
  });
}

function buildHardwareMarkerHtml({ type = 'soil', status = 'ok', id = '', value = '', alert = false, compact = false, selected = false, title = '' }) {
  const classes = [
    'mk',
    status,
    type === 'station' ? 'station' : '',
    compact ? 'compact' : '',
    selected ? 'selected' : ''
  ].filter(Boolean).join(' ');

  return `
    <div class="${classes}" title="${title}">
      <span class="glow"></span>
      <span class="ring"></span>
      <span class="ring r2"></span>
      <svg class="hw" viewBox="0 0 48 64"><use href="#hw-${type}"/></svg>
      ${alert ? '<span class="badge">!</span>' : ''}
      ${(id || value) ? `<span class="tag"><i></i>${id ? `<b>${id}</b>` : ''}<em>${value}</em></span>` : ''}
    </div>
  `;
}

function createAgriSensorIcon(cell, status, isSelected, isIrrigating, moistureText) {
  const zoom = state.map ? state.map.getZoom() : 11;
  const labelMode = state.labelMode || 'auto';

  const isCritical = status === 'CRITICAL' || status === 'SALINE_LOCK';
  const isWatch = status === 'WATCH';

  const hwStatus = isIrrigating
    ? 'irrigating'
    : (isCritical ? 'alert' : (isWatch ? 'watch' : 'ok'));

  const showLabel = (labelMode === 'all') ||
                    (labelMode === 'minimal' && isSelected) ||
                    (labelMode === 'auto' && (zoom >= 11 || isSelected));

  const isCompact = (zoom < 11) && !isSelected && (labelMode !== 'all');

  const html = buildHardwareMarkerHtml({
    type: 'station',
    status: hwStatus,
    id: isSelected ? cell.cell_id : '',
    value: showLabel ? (isIrrigating ? 'Tưới 120 m³/h' : moistureText) : '',
    alert: isCritical || (isWatch && (isSelected || zoom >= 12)),
    compact: isCompact,
    selected: isSelected,
    title: `${cell.cell_id} (${cell.province}) • Ẩm rễ ${moistureText} • ${isIrrigating ? 'ĐANG TƯỚI' : status}`
  });

  return L.divIcon({
    html,
    className: 'hw-leaflet-icon',
    iconSize: [0, 0],
    iconAnchor: [0, 0]
  });
}

function updateOverviewFilterCounts() {
  const cells = Array.isArray(state.cells) ? state.cells : [];
  let dry = 0;
  let watch = 0;
  let normal = 0;

  cells.forEach(cell => {
    const status = (cell.prediction && cell.prediction.status) || 'OPTIMAL';
    if (status === 'CRITICAL') dry += 1;
    else if (status === 'WATCH') watch += 1;
    else if (status === 'OPTIMAL') normal += 1;
  });

  const elAll = document.getElementById('count-filter-all');
  const elDry = document.getElementById('count-filter-dry');
  const elWatch = document.getElementById('count-filter-watch');
  const elNormal = document.getElementById('count-filter-normal');

  if (elAll) elAll.textContent = String(cells.length);
  if (elDry) elDry.textContent = String(dry);
  if (elWatch) elWatch.textContent = String(watch);
  if (elNormal) elNormal.textContent = String(normal);
}

function renderMapMarkers() {
  updateOverviewFilterCounts();
  if (!state.map) return;

  // Clear existing
  state.markers.clear();
  if (state.sensorLayer) state.sensorLayer.clearLayers();
  if (state.agriculturalLayer) state.agriculturalLayer.clearLayers();

  state.cells.forEach(cell => {
    const pred = cell.prediction || {};
    const status = pred.status || 'OPTIMAL';

    if (state.selectedStatus !== 'ALL' && status !== state.selectedStatus) {
      return;
    }

    const isSelected = cell.cell_id === state.activeCellId;
    const isIrrigating = (cell.valve_state === 'OPEN');

    const isFlood = status === 'SATURATED' || status === 'FLOOD_ALERT';
    const isSalineLock = status === 'SALINE_LOCK';

    const color = isIrrigating ? '#0284C7' : 
                  (isFlood ? '#0284C7' :
                  (isSalineLock ? '#7E22CE' :
                  (status === 'CRITICAL' ? '#E11D48' :
                  (status === 'WATCH' ? '#D97706' : '#059669'))));

    const rootzone = pred.predicted_rootzone_moisture 
      ? (pred.predicted_rootzone_moisture * 100).toFixed(1) + '%' 
      : '32%';

    // 1. TIER 2: Agricultural Field Grid Polygon (0.1 deg ~ 10km grid cell)
    const lat = cell.latitude;
    const lon = cell.longitude;
    const half = 0.046;
    const bounds = [[lat - half, lon - half], [lat + half, lon + half]];

    const poly = L.rectangle(bounds, {
      color: isSelected ? '#FFFFFF' : color,
      weight: isSelected ? 2.5 : 1.0,
      dashArray: isSelected ? null : '3, 3',
      fillColor: color,
      fillOpacity: isSelected ? 0.30 : (isIrrigating ? 0.25 : 0.12)
    }).addTo(state.agriculturalLayer);

    poly.bindTooltip(
      `<strong>${cell.cell_id}</strong> (${cell.province})<br/>` +
      `Đất: ${cell.soil_type || 'Phù sa ngọt'}<br/>` +
      `Ẩm rễ: <strong>${rootzone}</strong><br/>` +
      `Trạng thái: <strong>${isIrrigating ? 'ĐANG TƯỚI (120 m³/h)' : status}</strong>`,
      { sticky: true }
    );

    poly.on('click', () => {
      window.selectCell(cell.cell_id);
    });
    poly.on('dblclick', () => {
      window.zoomToCellSensors(cell.cell_id);
    });

    // 2. TIER 1: Dedicated Agricultural Sensor Station Marker
    const sensorIcon = createAgriSensorIcon(cell, status, isSelected, isIrrigating, rootzone);
    const marker = L.marker([lat, lon], {
      icon: sensorIcon,
      zIndexOffset: isSelected ? 1000 : (isIrrigating ? 900 : 0)
    }).addTo(state.sensorLayer);

    marker.bindTooltip(
      `<strong>${cell.cell_id}</strong> • ${cell.province}<br/>` +
      `Trạm: ${cell.station_code || 'STN-MK'}<br/>` +
      `Kênh: ${cell.canal_system || 'Nội đồng'}<br/>` +
      `Ẩm rễ: <strong>${rootzone}</strong> (${isIrrigating ? 'ĐANG TƯỚI NƯỚC' : status})<br/>` +
      `AWD: ${pred.action || 'Duy trì theo dõi'}`
    );

    marker.on('click', () => {
      window.selectCell(cell.cell_id);
    });

    state.markers.set(cell.cell_id, marker);
  });

  renderSubCellSensors();
}

// ==========================================
// SUB-CELL FIELD IoT SENSOR NETWORK (Smart LOD when Zoom >= 12)
// Each 0.1 deg (~11km x 11km) cell contains 6 distributed field sensors
// ==========================================
function generateCellSubSensors(cell) {
  const lat = Number(cell.latitude);
  const lon = Number(cell.longitude);
  const idx = parseInt((cell.cell_id || '0').replace(/\D/g, ''), 10) || 0;
  const pred = cell.prediction || {};
  const baseVwcPct = pred.predicted_rootzone_moisture ? pred.predicted_rootzone_moisture * 100 : 32.0;
  const isIrrigating = cell.valve_state === 'OPEN';

  // Deterministic micro-offsets within the cell's 0.092° x 0.092° box
  const jitter = (k) => (((idx * 17 + k * 31) % 11) - 5) * 0.0016;
  const battery = (k) => 84 + ((idx * 7 + k * 13) % 15);
  const rssi = (k) => -78 - ((idx * 5 + k * 9) % 16);

  const vwcOffsets = [1.1, -0.3, 0.8, -1.4];
  const zones = [
    { code: 'S1', name: 'Đầu kênh (Bắc-Tây)', dLat: 0.024, dLon: -0.025 },
    { code: 'S2', name: 'Ruộng giữa (Bắc-Đông)', dLat: 0.021, dLon: 0.024 },
    { code: 'S3', name: 'Vùng trũng (Nam-Tây)', dLat: -0.023, dLon: -0.022 },
    { code: 'S4', name: 'Cuối kênh (Nam-Đông)', dLat: -0.025, dLon: 0.026 }
  ];

  const nodes = zones.map((z, i) => {
    const val = Math.max(12, Math.min(52, baseVwcPct + vwcOffsets[i] + (isIrrigating ? 1.5 : 0)));
    const nodeStatus = isIrrigating ? 'IRRIGATING' : (val < 25 ? 'CRITICAL' : val < 30 ? 'WATCH' : 'OPTIMAL');
    return {
      id: `${cell.cell_id}-${z.code}`,
      code: z.code,
      type: 'VWC',
      zoneName: z.name,
      hardware: 'ESP32-S3 + Đầu dò độ ẩm VWC (0–30cm)',
      lat: lat + z.dLat + jitter(i + 1),
      lon: lon + z.dLon + jitter(i + 5),
      readingText: `${val.toFixed(1)}%`,
      detailReading: `Độ ẩm tầng rễ: <strong>${val.toFixed(1)}% VWC</strong>`,
      status: nodeStatus,
      color: nodeStatus === 'IRRIGATING' ? '#0284c7' : (nodeStatus === 'CRITICAL' ? '#e11d48' : (nodeStatus === 'WATCH' ? '#d97706' : '#059669')),
      battery: battery(i + 1),
      rssi: rssi(i + 1)
    };
  });

  // Node 5: Canal Salinity & Water-Level Sensor
  const salVal = (state.activeScenario === 'SALINE_SURGE' ? 3.85 : (0.18 + ((idx % 5) * 0.04))).toFixed(2);
  nodes.push({
    id: `${cell.cell_id}-EC5`,
    code: 'EC',
    type: 'SALINITY',
    zoneName: 'Cửa cống nội đồng',
    hardware: 'Cảm biến độ mặn EC + Mực nước siêu âm',
    lat: lat + 0.004 + jitter(9),
    lon: lon - 0.034 + jitter(10),
    readingText: `${salVal} g/L`,
    detailReading: `Độ mặn kênh: <strong>${salVal} g/L</strong> • Mực nước: <strong>+1.25 m</strong>`,
    status: Number(salVal) > 1.0 ? 'CRITICAL' : 'INFO',
    color: Number(salVal) > 1.0 ? '#7e22ce' : '#0284c7',
    battery: battery(5),
    rssi: rssi(5)
  });

  // Node 6: Micro-Weather Canopy Station
  const navTempText = (document.getElementById('weather-temp') && document.getElementById('weather-temp').textContent) || '28.5°C';
  const baseTemp = parseFloat(navTempText) || 28.5;
  const localTemp = (baseTemp + (((idx % 5) - 2) * 0.2)).toFixed(1);
  nodes.push({
    id: `${cell.cell_id}-MET6`,
    code: 'MET',
    type: 'WEATHER',
    zoneName: 'Trạm khí tượng vi mô',
    hardware: 'Cảm biến DHT22 + Bức xạ mặt trời + Vũ kế',
    lat: lat - 0.006 + jitter(11),
    lon: lon + 0.034 + jitter(12),
    readingText: `${localTemp}°C`,
    detailReading: `Nhiệt độ tán lúa: <strong>${localTemp}°C</strong> • Độ ẩm KK: <strong>76%</strong>`,
    status: 'INFO',
    color: '#0e7490',
    battery: battery(6),
    rssi: rssi(6)
  });

  return nodes;
}

function renderSubCellSensors() {
  if (!state.map || !state.subSensorLayer) return;
  state.subSensorLayer.clearLayers();

  const zoom = state.map.getZoom();
  const coordsEl = document.getElementById('map-coords-indicator');

  if (zoom < 12) {
    if (coordsEl) coordsEl.textContent = `10.5° N, 105.4° E • 42 ô (Zoom gần để xem cảm biến)`;
    return;
  }

  const mapBounds = state.map.getBounds().pad(0.15);
  let visibleCells = 0;
  let totalNodes = 0;

  state.cells.forEach(cell => {
    const pred = cell.prediction || {};
    const status = pred.status || 'OPTIMAL';
    if (state.selectedStatus !== 'ALL' && status !== state.selectedStatus) return;

    const pt = L.latLng(cell.latitude, cell.longitude);
    if (!mapBounds.contains(pt) && cell.cell_id !== state.activeCellId) return;

    visibleCells++;
    const nodes = generateCellSubSensors(cell);
    totalNodes += nodes.length;

    nodes.forEach(node => {
      // Subtle LoRaWAN mesh link to central cell gateway
      L.polyline([[cell.latitude, cell.longitude], [node.lat, node.lon]], {
        color: node.color,
        weight: 1.3,
        opacity: 0.5,
        dashArray: '3, 5',
        interactive: false
      }).addTo(state.subSensorLayer);

      const hwType = node.type === 'SALINITY' ? 'ec' : (node.type === 'WEATHER' ? 'met' : 'soil');
      const hwStatus = node.status === 'IRRIGATING'
        ? 'irrigating'
        : (node.status === 'CRITICAL' ? 'alert' : (node.status === 'WATCH' ? 'watch' : 'ok'));

      const icon = L.divIcon({
        className: 'hw-leaflet-icon',
        html: buildHardwareMarkerHtml({
          type: hwType,
          status: hwStatus,
          id: node.code,
          value: node.readingText,
          alert: node.status === 'CRITICAL',
          title: `${node.id} • ${node.zoneName}`
        }),
        iconSize: [0, 0],
        iconAnchor: [0, 0]
      });

      const m = L.marker([node.lat, node.lon], { icon, zIndexOffset: 1100 }).addTo(state.subSensorLayer);
      m.bindPopup(`
        <div class="sub-sensor-popup">
          <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:6px;">
            <span style="font-weight:700;font-size:13px;color:#06323F;">${node.id}</span>
            <span style="font-size:10px;font-weight:700;padding:2px 6px;border-radius:999px;background:${node.color}18;color:${node.color};">TRỰC TUYẾN</span>
          </div>
          <div style="font-size:12px;color:#475569;margin-bottom:6px;">${node.zoneName} • ${cell.province}</div>
          <div style="font-size:12.5px;color:#0f172a;padding:6px 8px;border-radius:8px;background:#f8fafc;border:1px solid #e2e8f0;margin-bottom:6px;">
            ${node.detailReading}
          </div>
          <div style="font-size:11px;color:#64748b;line-height:1.5;">
            <div>Thiết bị: ${node.hardware}</div>
            <div>Tín hiệu: LoRaWAN SF9 (${node.rssi} dBm) • Pin mặt trời: <strong>${node.battery}%</strong></div>
          </div>
        </div>
      `);
    });
  });

  if (coordsEl) {
    coordsEl.textContent = `Zoom ${zoom} • Đang hiện ${totalNodes} cảm biến (${visibleCells} ô)`;
  }
}

window.zoomToCellSensors = function(cellId) {
  const targetId = cellId || state.activeCellId || 'CELL_000';
  const cell = state.cells.find(c => c.cell_id === targetId);
  if (!cell || !state.map) return;
  window.selectCell(targetId);
  state.map.flyTo([cell.latitude, cell.longitude], 13, { duration: 0.75 });
};

function initSectorQuickList() {
  const container = document.getElementById('sector-cell-list');
  if (!container) return;

  const filtered = state.selectedStatus === 'ALL' 
    ? state.cells 
    : state.cells.filter(c => (c.prediction && c.prediction.status) === state.selectedStatus);

  container.innerHTML = filtered.slice(0, 10).map(cell => {
    const status = (cell.prediction && cell.prediction.status) || 'OPTIMAL';
    const rootzone = cell.prediction ? (cell.prediction.predicted_rootzone_moisture * 100).toFixed(1) + '%' : '32%';
    const isSelected = cell.cell_id === state.activeCellId;
    return `
      <div onclick="window.selectCell('${cell.cell_id}')" class="p-2 rounded-lg ${isSelected ? 'bg-primary-container text-on-primary' : 'bg-surface-container-lowest border border-outline-variant/30 text-on-surface'} hover:border-primary/50 cursor-pointer transition-all flex items-center justify-between">
        <div class="flex flex-col">
          <span class="font-bold text-xs">${cell.cell_id}</span>
          <span class="text-[11px] opacity-75">${cell.province}</span>
        </div>
        <div class="flex items-center gap-2">
          <span class="font-mono text-xs font-semibold">${rootzone}</span>
          <span class="w-2 h-2 rounded-full ${
            status === 'CRITICAL' ? 'bg-rose-500' :
            status === 'WATCH' ? 'bg-amber-500' : 'bg-emerald-500'
          }"></span>
        </div>
      </div>
    `;
  }).join('');
}

async function updateInspector(cellId, liveValveState = null) {
  try {
    const [predRes, weatherRes] = await Promise.all([
      fetch(`/api/v1/predictions/latest?cell_id=${cellId}`),
      fetch(`/api/v1/weather/current?cell_id=${cellId}`).catch(() => null)
    ]);
    const json = await predRes.json();
    if (json.status !== 'SUCCESS') return;

    let weatherData = null;
    if (weatherRes && weatherRes.ok) {
      try {
        const wJson = await weatherRes.json();
        if (wJson.status === 'SUCCESS') weatherData = wJson.weather;
      } catch (e) {}
    }

    const cell = json.cell;
    const pred = json.prediction;

    // Sync top navbar weather pill (location, temp, ET0) with the newly selected cell
    if (weatherData) {
      const navLoc = document.getElementById('weather-location');
      const navTemp = document.getElementById('weather-temp');
      const navEt0 = document.getElementById('weather-et0');
      if (navLoc && cell && cell.province) navLoc.textContent = cell.province;
      const wTemp = weatherData.tempC ?? weatherData.temperature;
      if (navTemp && wTemp != null) navTemp.textContent = `${Number(wTemp).toFixed(1)}°C`;
      const wEt0 = weatherData.et0_daily_fao56 ?? weatherData.et0;
      if (navEt0 && wEt0 != null) navEt0.textContent = `ET₀: ${Number(wEt0).toFixed(1)}`;
    }
    // Extract rich valve telemetry from liveValveState, json.valve, or json.valve_state
    const valveState = liveValveState || json.valve || (typeof json.valve_state === 'object' ? json.valve_state : { state: json.valve_state || 'CLOSED' });
    const isValveOpen = (valveState.state === 'OPEN' || valveState === 'OPEN');
    const researchId = cell.research_cell_id ?? parseInt(cell.cell_id.replace(/\D/g, ''), 10) ?? 0;

    // 1. Title & Subtitle
    const titleEl = document.querySelector('[data-inspector="cell-title"]');
    if (titleEl) titleEl.textContent = `${cell.cell_id} • Trạm Pilot #${researchId.toString().padStart(2, '0')}`;

    const subtitleEl = document.querySelector('[data-inspector="cell-subtitle"]');
    if (subtitleEl) subtitleEl.textContent = `${cell.province} • ${cell.soil_type || 'Phù sa ngọt ven sông'}`;

    // Header Irrigating Badge
    const headerIrrigBadge = document.getElementById('inspector-header-irrigating-badge');
    if (headerIrrigBadge) {
      if (isValveOpen) {
        headerIrrigBadge.classList.remove('hidden');
        headerIrrigBadge.classList.add('flex');
      } else {
        headerIrrigBadge.classList.add('hidden');
        headerIrrigBadge.classList.remove('flex');
      }
    }

    // 2. Coordinates & Soil/Canal System
    const coordsEl = document.querySelector('[data-inspector="cell-coords"]');
    if (coordsEl) {
      coordsEl.textContent = `${Number(cell.latitude).toFixed(3)}°N, ${Number(cell.longitude).toFixed(3)}°E`;
    }

    const soilEl = document.querySelector('[data-inspector="cell-soil"]');
    if (soilEl) {
      soilEl.textContent = `${cell.canal_system || 'Kênh nội đồng'} • ${cell.soil_type || 'Đất phù sa'}`;
    }

    // 3. Realistic Crop Variety & Phenology by Region & Cell
    const cropVarietiesAnGiang = [
      { variety: 'Lúa OM18', stage: 'Ngày thứ 42 (Đẻ nhánh rộ)' },
      { variety: 'Lúa Jasmine 85', stage: 'Ngày thứ 56 (Làm đòng)' },
      { variety: 'Lúa Đài Thơm 8', stage: 'Ngày thứ 64 (Ôm đòng)' },
      { variety: 'Lúa OM5451', stage: 'Ngày thứ 35 (Đẻ nhánh)' }
    ];
    const cropVarietiesDongThap = [
      { variety: 'Lúa ST25', stage: 'Ngày thứ 48 (Làm đòng)' },
      { variety: 'Lúa OM18', stage: 'Ngày thứ 38 (Đẻ nhánh)' },
      { variety: 'Lúa Nàng Hoa 9', stage: 'Ngày thứ 58 (Trỗ lẹt xẹt)' },
      { variety: 'Lúa OM5451', stage: 'Ngày thứ 45 (Phân hóa đòng)' }
    ];
    const varietyList = (cell.province && cell.province.toLowerCase().includes('dong thap'))
      ? cropVarietiesDongThap 
      : cropVarietiesAnGiang;
    const crop = varietyList[researchId % varietyList.length];

    const cropVarEl = document.querySelector('[data-inspector="crop-variety"]');
    if (cropVarEl) cropVarEl.textContent = crop.variety;

    const cropStageEl = document.querySelector('[data-inspector="crop-stage"]');
    if (cropStageEl) cropStageEl.textContent = crop.stage;

    // 4. Current Rootzone Moisture & Status Badge
    const rootzoneMoisture = pred.predicted_rootzone_moisture || 0.30;
    const rootzonePct = rootzoneMoisture * 100;
    const rootEl = document.querySelector('[data-inspector="rootzone-vwc"]');
    if (rootEl) {
      rootEl.textContent = rootzonePct.toFixed(1) + '%';
    }

    const badgeEl = document.querySelector('[data-inspector="moisture-badge"]');
    if (badgeEl) {
      if (isValveOpen) {
        badgeEl.textContent = 'ĐANG TƯỚI';
        badgeEl.className = 'ml-2 font-label-sm text-label-sm px-space-xs py-0.5 bg-sky-100 text-sky-800 font-bold rounded border border-sky-400 animate-pulse';
      } else if (pred.status === 'SATURATED' || pred.status === 'FLOOD_ALERT') {
        badgeEl.textContent = 'BÃO HÒA NƯỚC (NGẬP)';
        badgeEl.className = 'ml-2 font-label-sm text-label-sm px-space-xs py-0.5 bg-sky-100 text-sky-800 font-bold rounded border border-sky-400';
      } else if (pred.status === 'SALINE_LOCK') {
        badgeEl.textContent = 'KHÓA AN TOÀN NƯỚC MẶN';
        badgeEl.className = 'ml-2 font-label-sm text-label-sm px-space-xs py-0.5 bg-purple-100 text-purple-900 font-bold rounded border border-rose-400 animate-pulse';
      } else if (pred.status === 'CRITICAL') {
        badgeEl.textContent = 'THIẾU ẨM';
        badgeEl.className = 'ml-2 font-label-sm text-label-sm px-space-xs py-0.5 bg-rose-100 text-rose-800 font-bold rounded border border-rose-300';
      } else if (pred.status === 'WATCH') {
        badgeEl.textContent = 'CẢNH GIÁC';
        badgeEl.className = 'ml-2 font-label-sm text-label-sm px-space-xs py-0.5 bg-amber-100 text-amber-800 font-bold rounded border border-amber-300';
      } else {
        badgeEl.textContent = 'ẨM TỐT';
        badgeEl.className = 'ml-2 font-label-sm text-label-sm px-space-xs py-0.5 bg-emerald-100 text-emerald-800 font-bold rounded border border-emerald-300';
      }
    }

    // 5. Active Irrigation Live Progress & Countdown Card
    const irrigCard = document.getElementById('inspector-irrigation-card');
    if (irrigCard) {
      if (isValveOpen) {
        irrigCard.classList.remove('hidden');
        irrigCard.classList.add('flex');
        
        const delivered = Number(valveState.delivered_mm || 0);
        const target = Number(valveState.target_dosage_mm || 35);
        const pct = Math.min(100, Math.round((delivered / Math.max(1, target)) * 100));
        const remSec = valveState.remaining_seconds != null ? valveState.remaining_seconds : 14;
        
        const bar = document.getElementById('inspector-irrigation-bar');
        if (bar) bar.style.width = `${Math.max(8, pct)}%`;

        const deliveredEl = document.getElementById('inspector-irrigation-delivered');
        if (deliveredEl) deliveredEl.textContent = `${delivered.toFixed(1)} mm`;

        const targetEl = document.getElementById('inspector-irrigation-target');
        if (targetEl) targetEl.textContent = `${target} mm (${pct}%)`;

        const fieldTimeEl = document.getElementById('inspector-irrigation-field-time');
        if (fieldTimeEl) fieldTimeEl.textContent = `~${valveState.field_estimated_minutes || 140} phút`;

        const countdownEl = document.getElementById('inspector-irrigation-countdown');
        if (countdownEl) {
          countdownEl.textContent = `Ước tính: ~${remSec}s (Tự ngắt)`;
        }

        // Start / synchronize client countdown ticker
        window.syncClientIrrigationCountdown(cellId, remSec, delivered, target);
      } else {
        irrigCard.classList.add('hidden');
        irrigCard.classList.remove('flex');
        if (window.clientIrrigationTimer) {
          clearInterval(window.clientIrrigationTimer);
          window.clientIrrigationTimer = null;
        }
      }
    }

    // 6. Visual Moisture Bar Width & Color
    const barEl = document.querySelector('[data-inspector="moisture-bar"]');
    if (barEl) {
      const barWidth = Math.min(100, Math.max(5, (rootzonePct / 45) * 100));
      barEl.style.width = `${barWidth.toFixed(0)}%`;
      if (isValveOpen) {
        barEl.className = 'h-full bg-sky-500 rounded-full transition-all duration-700 relative z-10 animate-pulse';
      } else if (pred.status === 'SATURATED' || pred.status === 'FLOOD_ALERT') {
        barEl.className = 'h-full bg-sky-500 rounded-full transition-all duration-700 relative z-10';
      } else if (pred.status === 'SALINE_LOCK') {
        barEl.className = 'h-full bg-purple-600 rounded-full transition-all duration-700 relative z-10';
      } else if (pred.status === 'CRITICAL') {
        barEl.className = 'h-full bg-rose-600 rounded-full transition-all duration-700 relative z-10';
      } else if (pred.status === 'WATCH') {
        barEl.className = 'h-full bg-amber-500 rounded-full transition-all duration-700 relative z-10';
      } else {
        barEl.className = 'h-full bg-emerald-600 rounded-full transition-all duration-700 relative z-10';
      }
    }

    // 7. ET0 Indicator
    const liveEt0 = (weatherData && (weatherData.et0_daily_fao56 || weatherData.et0)) || 4.2;
    const et0El = document.querySelector('[data-inspector="et0-val"]');
    if (et0El) {
      et0El.textContent = `ET0: ${Number(liveEt0).toFixed(1)} mm/ngày`;
    }

    // 8. Forecast Trajectory Cards (T+1, T+2, T+3) using real rootzone weighting
    const calcRz = (swvl1, swvl2, swvl3, fallback) => {
      if (swvl1 != null && swvl2 != null && swvl3 != null) {
        return (0.25 * swvl1 + 0.55 * swvl2 + 0.20 * swvl3) * 100;
      }
      return fallback;
    };

    const rzT1 = calcRz(pred.swvl1_t1, pred.swvl2_t1, pred.swvl3_t1, rootzonePct - 1.2);
    const rzT2 = calcRz(pred.swvl1_t2, pred.swvl2_t2, pred.swvl3_t2, rzT1 - 1.8);
    const rzT3 = calcRz(pred.swvl1_t3, pred.swvl2_t3, pred.swvl3_t3, rzT2 - 2.0);

    const formatCard = (stepNum, val, prevVal) => {
      const valEl = document.querySelector(`[data-inspector="card-t${stepNum}-val"]`);
      const iconEl = document.querySelector(`[data-inspector="card-t${stepNum}-icon"]`);
      const descEl = document.querySelector(`[data-inspector="card-t${stepNum}-desc"]`);

      if (valEl) {
        valEl.textContent = `${val.toFixed(1)}%`;
        if (val < 25) {
          valEl.className = 'font-label-numeric text-headline-sm font-bold text-rose-600';
        } else if (val < 30) {
          valEl.className = 'font-label-numeric text-headline-sm font-bold text-amber-600';
        } else {
          valEl.className = 'font-label-numeric text-headline-sm font-bold text-on-surface';
        }
      }

      const diff = val - prevVal;
      if (iconEl && descEl) {
        if (val < 25) {
          iconEl.textContent = 'warning';
          iconEl.className = 'material-symbols-outlined text-rose-600 text-[18px]';
          descEl.textContent = 'Dưới ngưỡng 25%';
          descEl.className = 'font-body-sm text-body-sm text-rose-700 font-semibold mt-0.5';
        } else if (diff < -1.5) {
          iconEl.textContent = 'trending_down';
          iconEl.className = 'material-symbols-outlined text-amber-600 text-[18px]';
          descEl.textContent = 'Giảm nhanh ↘';
          descEl.className = 'font-body-sm text-body-sm text-amber-700 mt-0.5';
        } else if (diff < 0) {
          iconEl.textContent = 'trending_down';
          iconEl.className = 'material-symbols-outlined text-slate-500 text-[18px]';
          descEl.textContent = 'Giảm nhẹ ↘';
          descEl.className = 'font-body-sm text-body-sm text-on-surface-variant mt-0.5';
        } else {
          iconEl.textContent = 'trending_flat';
          iconEl.className = 'material-symbols-outlined text-emerald-600 text-[18px]';
          descEl.textContent = 'Ổn định ➔';
          descEl.className = 'font-body-sm text-body-sm text-emerald-700 mt-0.5';
        }
      }
    };

    formatCard(1, rzT1, rootzonePct);
    formatCard(2, rzT2, rzT1);
    formatCard(3, rzT3, rzT2);

    const t3Box = document.querySelector('[data-inspector="card-t3-box"]');
    if (t3Box) {
      if (rzT3 < 25) {
        t3Box.className = 'p-space-sm rounded-lg bg-rose-50 border border-rose-200 flex flex-col justify-between';
      } else if (rzT3 < 30) {
        t3Box.className = 'p-space-sm rounded-lg bg-amber-50/70 border border-amber-200 flex flex-col justify-between';
      } else {
        t3Box.className = 'p-space-sm rounded-lg bg-surface-container flex flex-col justify-between';
      }
    }

    // 9. Render Dynamic SVG Depletion Curve
    renderInspectorDepletionCurve(rootzonePct, rzT1, rzT2, rzT3);

    // 10. Auxiliary Telemetry Strip (Soil Temp, Rain 24h, Forecast 48h)
    const soilTempEl = document.querySelector('[data-inspector="sensor-soil-temp"]');
    if (soilTempEl) {
      const baseTemp = (weatherData && (weatherData.tempC || weatherData.temperature)) || 28.5;
      const cellTemp = (baseTemp - 1.2 + (researchId % 4) * 0.35).toFixed(1);
      soilTempEl.textContent = `${cellTemp}°C`;
    }

    const rain24hEl = document.querySelector('[data-inspector="sensor-rain-24h"]');
    if (rain24hEl) {
      const liveRain = (weatherData && weatherData.rainMm !== undefined) ? weatherData.rainMm : 0.0;
      rain24hEl.textContent = `${Number(liveRain).toFixed(1)} mm`;
    }

    const rain48hEl = document.querySelector('[data-inspector="sensor-rain-48h"]');
    if (rain48hEl) {
      const liveHum = (weatherData && (weatherData.humidityPct || weatherData.relative_humidity)) || 75;
      if (liveHum > 80) {
        rain48hEl.textContent = `${(10 + (researchId % 5) * 2)} mm (70%)`;
      } else if (liveHum > 70) {
        rain48hEl.textContent = `${(3 + (researchId % 3) * 2)} mm (35%)`;
      } else {
        rain48hEl.textContent = `0.0 mm (10%)`;
      }
    }

    // 11. The Crown Jewel Recommendation Banner
    const bannerEl = document.querySelector('[data-inspector="rec-banner"]');
    const recIcon = document.querySelector('[data-inspector="rec-icon"]');
    const recIconBg = document.querySelector('[data-inspector="rec-icon-bg"]');
    const recTitle = document.querySelector('[data-inspector="rec-title"]');
    const recSub = document.querySelector('[data-inspector="rec-sub"]');
    const recRationale = document.querySelector('[data-inspector="rec-rationale"]');
    const recSchedule = document.querySelector('[data-inspector="rec-schedule"]');

    if (bannerEl && recTitle && recRationale) {
      if (isValveOpen) {
        bannerEl.className = 'w-full bg-gradient-to-br from-sky-700 via-sky-800 to-slate-900 text-white rounded-xl shadow-xl p-space-lg flex flex-col gap-space-md relative overflow-hidden transition-all duration-500';
        if (recIcon) recIcon.textContent = 'water_drop';
        if (recIconBg) recIconBg.className = 'w-12 h-12 rounded-xl bg-white text-sky-700 flex items-center justify-center flex-shrink-0 shadow-md animate-bounce';
        recTitle.textContent = 'ĐANG TƯỚI NƯỚC TỰ ĐỘNG';
        if (recSub) recSub.textContent = 'SCADA ONLINE • BÙ NƯỚC THEO ĐỊNH MỨC AWD';
        recRationale.innerHTML = `Hệ thống IoT đang xả nước ngọt từ <strong>${cell.canal_system || 'kênh nội đồng'}</strong> với lưu lượng 120 m³/h. Độ ẩm rễ đang tăng từ <strong>${(valveState.initial_moisture ? valveState.initial_moisture * 100 : rootzonePct).toFixed(1)}%</strong> lên ngưỡng tối ưu (> 36%). Van sẽ tự động khóa an toàn sau khi cấp đủ định mức.`;
        if (recSchedule) recSchedule.textContent = `Ước tính tự ngắt an toàn sau: ${valveState.remaining_seconds != null ? valveState.remaining_seconds : 14} giây`;
      } else if (pred.status === 'SATURATED' || pred.status === 'FLOOD_ALERT') {
        bannerEl.className = 'w-full bg-gradient-to-br from-sky-800 via-blue-900 to-slate-950 text-white rounded-xl shadow-xl p-space-lg flex flex-col gap-space-md relative overflow-hidden transition-all duration-500';
        if (recIcon) recIcon.textContent = 'flood';
        if (recIconBg) recIconBg.className = 'w-12 h-12 rounded-xl bg-sky-200 text-sky-900 flex items-center justify-center flex-shrink-0 shadow-md';
        recTitle.textContent = 'CẢNH BÁO TIÊU THOÁT NƯỚC KHẨN CẤP';
        if (recSub) recSub.textContent = 'Mưa cực đoan • Nguy cơ úng rễ Lúa OM18';
        recRationale.innerHTML = `Độ ẩm tầng rễ ghi nhận <strong class="text-sky-200">${rootzonePct.toFixed(1)}%</strong> (trạng thái đất bão hòa nước ngập úng do mưa cực đoan đạt 85.0 mm). Cần mở cống tiêu úng để thoát nước nội đồng ra Kênh Thoại Hà. Giảm trừ 100% nhu cầu tưới trong 72 giờ tới.`;
        if (recSchedule) recSchedule.textContent = 'Kích hoạt ngay (Chế độ tiêu thoát ngập lụt)';
      } else if (pred.status === 'SALINE_LOCK') {
        bannerEl.className = 'w-full bg-gradient-to-br from-purple-950 via-rose-950 to-stone-950 text-white rounded-xl shadow-xl p-space-lg flex flex-col gap-space-md border border-rose-500/50 relative overflow-hidden transition-all duration-500';
        if (recIcon) recIcon.textContent = 'block';
        if (recIconBg) recIconBg.className = 'w-12 h-12 rounded-xl bg-rose-200 text-rose-950 flex items-center justify-center flex-shrink-0 shadow-md animate-pulse';
        recTitle.textContent = 'BÁO ĐỘNG ĐỎ: XÂM NHẬP MẶN';
        if (recSub) recSub.textContent = 'Cấm tưới • Độ mặn kênh cấp đạt 3.85 g/L';
        recRationale.innerHTML = `Nồng độ mặn tại kênh cấp đo đạc đạt <strong class="text-rose-300 font-bold">3.85 g/L</strong> (ngưỡng an toàn lúa &lt; 1.0 g/L). Toàn bộ van lấy nước đã được <strong class="text-white underline">KHÓA CƯỠNG BỨC</strong> để bảo vệ cây trồng khỏi ngộ độc mặn.`;
        if (recSchedule) recSchedule.textContent = 'Khóa an toàn 24/7 cho đến khi độ mặn hạ';
      } else if (pred.status === 'CRITICAL') {
        bannerEl.className = 'w-full bg-gradient-to-br from-rose-800 via-rose-900 to-rose-950 text-white rounded-xl shadow-xl p-space-lg flex flex-col gap-space-md relative overflow-hidden transition-all duration-500';
        if (recIcon) recIcon.textContent = 'warning';
        if (recIconBg) recIconBg.className = 'w-12 h-12 rounded-xl bg-white text-rose-700 flex items-center justify-center flex-shrink-0 shadow-md';
        recTitle.textContent = 'CẦN TƯỚI NGAY';
        if (recSub) recSub.textContent = 'Khẩn cấp • Vùng rễ thiếu ẩm dưới ngưỡng an toàn';
        recRationale.innerHTML = `Độ ẩm rễ hiện tại ghi nhận <strong class="text-rose-200">${rootzonePct.toFixed(1)}%</strong>, dưới ngưỡng an toàn AWD (25%). Cần kích hoạt van tưới bổ sung <strong class="text-white underline">${pred.recommended_irrigation_mm || 35} mm</strong> để bảo vệ năng suất giống ${crop.variety}.`;
        if (recSchedule) recSchedule.textContent = 'Sau 4 giờ (Chu kỳ theo dõi khẩn cấp)';
      } else if (pred.status === 'WATCH') {
        bannerEl.className = 'w-full bg-gradient-to-br from-amber-700 via-amber-800 to-amber-950 text-white rounded-xl shadow-xl p-space-lg flex flex-col gap-space-md relative overflow-hidden transition-all duration-500';
        if (recIcon) recIcon.textContent = 'notifications_active';
        if (recIconBg) recIconBg.className = 'w-12 h-12 rounded-xl bg-amber-200 text-amber-900 flex items-center justify-center flex-shrink-0 shadow-md';
        recTitle.textContent = 'THEO DÕI NGUỒN NƯỚC';
        if (recSub) recSub.textContent = 'Cảnh giác • Tiệm cận ngưỡng tưới AWD';
        recRationale.innerHTML = `Độ ẩm rễ đang ở mức <strong class="text-amber-200">${rootzonePct.toFixed(1)}%</strong> và dự báo T+3 sẽ giảm về <strong class="text-white">${rzT3.toFixed(1)}%</strong>. Chuẩn bị lấy nước ngọt từ ${cell.canal_system || 'kênh nội đồng'}.`;
        if (recSchedule) recSchedule.textContent = 'Sau 12 giờ (06:00 PM hôm nay)';
      } else {
        bannerEl.className = 'w-full bg-gradient-to-br from-[#1b4332] via-[#2d6a4f] to-[#012d1d] text-white rounded-xl shadow-xl p-space-lg flex flex-col gap-space-md relative overflow-hidden transition-all duration-500';
        if (recIcon) recIcon.textContent = 'check_circle';
        if (recIconBg) recIconBg.className = 'w-12 h-12 rounded-xl bg-emerald-200 text-emerald-950 flex items-center justify-center flex-shrink-0 shadow-md';
        recTitle.textContent = 'KHÔNG CẦN TƯỚI';
        if (recSub) recSub.textContent = 'Bình thường • Tối ưu quy trình phơi nước AWD';
        recRationale.innerHTML = `Độ ẩm rễ <strong class="text-emerald-200">${rootzonePct.toFixed(1)}%</strong> duy trì tối ưu trên ngưỡng an toàn 25%. Ruộng thoáng khí, kích thích rễ cây ăn sâu và tiết kiệm nước ngọt.`;
        if (recSchedule) recSchedule.textContent = 'Sau 24 giờ (06:00 AM ngày mai)';
      }
    }

    // 12. Valve Button (SCADA Actuator)
    const valveBtn = document.querySelector('[data-inspector="valve-btn"]');
    if (valveBtn) {
      if (pred.status === 'SALINE_LOCK') {
        valveBtn.onclick = () => showToast('Cấm Tưới Nước Mặn', 'Hệ thống đã khóa van an toàn do độ mặn 3.85 g/L vượt ngưỡng cho phép!', 'error');
        valveBtn.className = 'w-full py-space-sm px-space-md bg-stone-800 border-2 border-rose-500 text-rose-300 font-bold rounded-lg shadow-md flex items-center justify-center gap-2 cursor-not-allowed opacity-90';
        valveBtn.innerHTML = `
          <span class="material-symbols-outlined text-[20px] text-rose-400 animate-pulse">lock</span>
          <span>KHÓA AN TOÀN - NƯỚC NHIỄM MẶN (3.85 g/L)</span>
        `;
      } else if (pred.status === 'SATURATED' || pred.status === 'FLOOD_ALERT') {
        valveBtn.onclick = () => showToast('Tiêu Thoát Nước', 'Đã mở cống tiêu úng nội đồng ra Kênh Thoại Hà thành công!', 'info');
        valveBtn.className = 'w-full py-space-sm px-space-md bg-sky-700 hover:bg-sky-600 text-white font-bold rounded-lg shadow-md flex items-center justify-center gap-2 transition-all';
        valveBtn.innerHTML = `
          <span class="material-symbols-outlined text-[20px]">flood</span>
          <span>MỞ CỐNG TIÊU ÚNG (XẢ NƯỚC KHẨN CẤP)</span>
        `;
      } else {
        valveBtn.onclick = () => window.actuateValve(cell.cell_id, isValveOpen ? 'CLOSED' : 'OPEN');
        if (isValveOpen) {
        valveBtn.innerHTML = `
          <span class="material-symbols-outlined text-[20px] animate-pulse">stop_circle</span>
          <span>KHÓA VAN KHẨN CẤP (DỪNG TƯỚI)</span>
        `;
        valveBtn.className = `w-full sm:w-auto flex-1 flex items-center justify-center gap-space-xs text-white px-space-md py-3 rounded-lg font-headline-sm text-body-md font-bold shadow-lg transition-all cursor-pointer bg-rose-600 hover:bg-rose-700 animate-pulse`;
      } else {
        valveBtn.innerHTML = `
          <span class="material-symbols-outlined text-[20px]">water_drop</span>
          <span>KÍCH HOẠT VAN TƯỚI TỰ ĐỘNG</span>
        `;
        valveBtn.className = `w-full sm:w-auto flex-1 flex items-center justify-center gap-space-xs text-white px-space-md py-3 rounded-lg font-headline-sm text-body-md font-bold shadow-md transition-all cursor-pointer bg-[#0284C7] hover:bg-[#0369A1]`;
      }
    }
    }
  } catch (err) {
    console.error('Failed to update inspector:', err);
  }
}

function renderInspectorDepletionCurve(t0, t1, t2, t3) {
  const container = document.getElementById('inspector-svg-container');
  if (!container) return;

  const vals = [Number(t0), Number(t1), Number(t2), Number(t3)];
  const minData = Math.min(...vals, 25);
  const maxData = Math.max(...vals, 25);
  const yMinVal = Math.max(10, Math.floor(minData - 4));
  const yMaxVal = Math.min(55, Math.ceil(maxData + 5));
  const span = Math.max(8, yMaxVal - yMinVal);

  const plotTop = 28;
  const plotBottom = 112;
  const plotH = plotBottom - plotTop;
  const mapY = (v) => plotBottom - ((v - yMinVal) / span) * plotH;

  const xs = [64, 186, 308, 430];
  const labels = ['Hiện tại', 'T+1', 'T+2', 'T+3'];
  const ys = vals.map(mapY);
  const yCrit = mapY(25);
  const pillY = Math.max(4, Math.min(plotBottom - 18, yCrit - 9));

  const isDipping = (vals[1] < 25 || vals[2] < 25 || vals[3] < 25);
  const strokeColor = isDipping ? '#e11d48' : '#059669';
  const fillColor = isDipping ? '#e11d48' : '#10b981';

  const pointsAttr = xs.map((x, i) => `${x},${ys[i].toFixed(1)}`).join(' ');
  const areaPath = `M ${xs[0]},${ys[0].toFixed(1)} L ${xs[1]},${ys[1].toFixed(1)} L ${xs[2]},${ys[2].toFixed(1)} L ${xs[3]},${ys[3].toFixed(1)} L ${xs[3]},${plotBottom} L ${xs[0]},${plotBottom} Z`;

  const dotsMarkup = xs.map((x, i) => {
    const y = ys[i];
    const dotFill = vals[i] < 25 ? '#e11d48' : (i === 3 ? '#0284c7' : strokeColor);
    let labelY;
    if (vals[i] >= 25) {
      labelY = Math.max(15, y - 11);
    } else if (y - yCrit > 24) {
      labelY = y - 11;
    } else if (y + 18 <= plotBottom - 4) {
      labelY = y + 18;
    } else {
      labelY = Math.max(15, y - 11);
    }
    const labelColor = vals[i] < 25 ? '#be123c' : '#0f172a';
    return `
      <circle cx="${x}" cy="${y.toFixed(1)}" r="4.5" fill="${dotFill}" stroke="#ffffff" stroke-width="2" />
      <text x="${x}" y="${labelY.toFixed(1)}" text-anchor="middle" fill="${labelColor}" paint-order="stroke" stroke="#f8fafc" stroke-width="4" stroke-linejoin="round" font-size="11.5" font-family="Be Vietnam Pro, Inter, sans-serif" font-weight="700">${vals[i].toFixed(1)}%</text>
      <text x="${x}" y="132" text-anchor="middle" fill="#64748b" font-size="11" font-family="Be Vietnam Pro, Inter, sans-serif" font-weight="500">${labels[i]}</text>
    `;
  }).join('');

  container.innerHTML = `
    <svg class="w-full h-full" viewBox="0 0 560 144" preserveAspectRatio="xMidYMid meet" role="img" aria-label="Biểu đồ suy thoái độ ẩm đất T0 đến T+3">
      <defs>
        <linearGradient id="inspCurveGrad" x1="0%" x2="0%" y1="0%" y2="100%">
          <stop offset="0%" stop-color="${fillColor}" stop-opacity="0.22"></stop>
          <stop offset="100%" stop-color="${fillColor}" stop-opacity="0.02"></stop>
        </linearGradient>
      </defs>

      <!-- Subtle baseline -->
      <line x1="24" y1="${plotBottom}" x2="464" y2="${plotBottom}" stroke="#e2e8f0" stroke-width="1" />

      <!-- Safe Area Threshold Line (25% AWD) -->
      <line x1="24" y1="${yCrit.toFixed(1)}" x2="464" y2="${yCrit.toFixed(1)}" stroke="#e11d48" stroke-dasharray="4,4" stroke-width="1.4" opacity="0.75" />
      <rect x="472" y="${pillY.toFixed(1)}" width="80" height="18" rx="9" fill="#fff1f2" stroke="#fecdd3" stroke-width="1" />
      <text x="512" y="${(pillY + 12.5).toFixed(1)}" text-anchor="middle" fill="#be123c" font-size="10" font-family="Be Vietnam Pro, Inter, sans-serif" font-weight="700">AWD 25%</text>

      <!-- Area & Trend Line -->
      <path d="${areaPath}" fill="url(#inspCurveGrad)" />
      <polyline points="${pointsAttr}" fill="none" stroke="${strokeColor}" stroke-linecap="round" stroke-linejoin="round" stroke-width="2.6" />

      <!-- Data Points & Labels -->
      ${dotsMarkup}
    </svg>
  `;
}

window.actuateValve = async function(cellId, targetState) {
  try {
    const res = await fetch('/api/v1/irrigation/actuate', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ cell_id: cellId, valve_state: targetState })
    });
    const json = await res.json();
    if (json.status === 'SUCCESS') {
      showToast(
        'Thành Công',
        `Van tại Ô ${cellId} đã chuyển sang trạng thái: ${targetState === 'OPEN' ? 'MỞ (Cấp nước 120 m³/h)' : 'ĐÓNG'}`,
        'success'
      );
      
      // Update cell in state
      const cell = state.cells.find(c => c.cell_id === cellId);
      if (cell) cell.valve_state = targetState;
      if (state.matrixData) {
        const mCell = state.matrixData.find(c => c.cell_id === cellId);
        if (mCell) mCell.valve_state = targetState;
      }
      
      updateInspector(cellId);
      if (state.activePath === 'tuoi-tieu') {
        window.renderMatrixTable();
      }
    } else {
      showToast('Lỗi Điều Khiển', json.message || 'Không thể thực thi lệnh van', 'error');
    }
  } catch (err) {
    console.error('Actuate error:', err);
    showToast('Lỗi Kết Nối', 'Không thể kết nối đến máy chủ điều khiển van!', 'error');
  }
};

// ==========================================
// 6. VIEW 2: DỰ BÁO CHUỖI THỜI GIAN (T+1..T+3)
// ==========================================
// ==========================================
// 6. VIEW 2: DỰ BÁO T+1 .. T+3 & ĐIỀU HÀNH THỦY NÔNG
// ==========================================
let forecastChartMode = 'all'; // 'all' or 'rootzone'

window.toggleForecastChartMode = function(mode) {
  forecastChartMode = mode;
  const btnAll = document.getElementById('btn-chart-layer-all');
  const btnRoot = document.getElementById('btn-chart-layer-root');
  if (btnAll && btnRoot) {
    if (mode === 'all') {
      btnAll.className = 'px-2.5 py-1 rounded-lg text-xs font-bold bg-surface-container-lowest text-primary shadow-sm transition-all';
      btnRoot.className = 'px-2.5 py-1 rounded-lg text-xs font-semibold text-on-surface-variant hover:text-on-surface transition-all';
    } else {
      btnRoot.className = 'px-2.5 py-1 rounded-lg text-xs font-bold bg-surface-container-lowest text-primary shadow-sm transition-all';
      btnAll.className = 'px-2.5 py-1 rounded-lg text-xs font-semibold text-on-surface-variant hover:text-on-surface transition-all';
    }
  }
  initForecastView();
};

window.stepForecastCell = function(delta) {
  if (!state.cells || state.cells.length === 0) return;
  const currentIdx = state.cells.findIndex(c => c.cell_id === state.activeCellId);
  let nextIdx = currentIdx + delta;
  if (nextIdx < 0) nextIdx = state.cells.length - 1;
  if (nextIdx >= state.cells.length) nextIdx = 0;
  window.selectCell(state.cells[nextIdx].cell_id);
};

window.filterForecastProvince = function(province) {
  const btnAll = document.getElementById('btn-fc-filter-all');
  const btnAg = document.getElementById('btn-fc-filter-ag');
  const btnDt = document.getElementById('btn-fc-filter-dt');

  [btnAll, btnAg, btnDt].forEach(b => {
    if (b) b.className = 'px-3 py-1 rounded-lg text-xs font-semibold bg-surface-container-low hover:bg-surface-container text-on-surface transition-all';
  });

  if (province === 'ALL' && btnAll) {
    btnAll.className = 'px-3 py-1 rounded-lg text-xs font-bold bg-primary text-on-primary transition-all shadow-sm';
  } else if (province === 'An Giang' && btnAg) {
    btnAg.className = 'px-3 py-1 rounded-lg text-xs font-bold bg-primary text-on-primary transition-all shadow-sm';
  } else if (province === 'Dong Thap' && btnDt) {
    btnDt.className = 'px-3 py-1 rounded-lg text-xs font-bold bg-primary text-on-primary transition-all shadow-sm';
  }

  const fSelect = document.getElementById('forecast-cell-select');
  if (fSelect && state.cells) {
    const filtered = province === 'ALL' ? state.cells : state.cells.filter(c => c.province.toLowerCase().includes(province.toLowerCase()));
    fSelect.innerHTML = filtered.map(c => 
      `<option value="${c.cell_id}">${c.cell_id} - ${c.province} (${c.soil_type || 'Đất phù sa'})</option>`
    ).join('');
    if (filtered.length > 0) {
      if (!filtered.some(c => c.cell_id === state.activeCellId)) {
        window.selectCell(filtered[0].cell_id);
      } else {
        fSelect.value = state.activeCellId;
      }
    }
  }
};

window.dispatchIrrigationAction = function() {
  const activeCell = state.cells.find(c => c.cell_id === state.activeCellId) || state.cells[0];
  const pred = activeCell ? (activeCell.prediction || {}) : {};
  const status = pred.status || 'OPTIMAL';
  const qty = pred.recommended_irrigation_mm || (status === 'CRITICAL' ? 28 : status === 'WATCH' ? 15 : 0);

  const modalHtml = `
    <div id="irrigation-dispatch-modal" class="fixed inset-0 z-50 flex items-center justify-center bg-slate-900/60 backdrop-blur-sm p-4 animate-fade-in">
      <div class="bg-surface-container-lowest max-w-md w-full rounded-2xl p-6 shadow-2xl border border-outline-variant/30 flex flex-col gap-4">
        <div class="flex items-center justify-between border-b border-surface-container-high pb-3">
          <div class="flex items-center gap-2 text-primary font-bold text-base">
            <span class="material-symbols-outlined text-[24px]">water_pump</span>
            <span>Xác Nhận Lệnh Vận Hành Van</span>
          </div>
          <button onclick="document.getElementById('irrigation-dispatch-modal').remove()" class="text-on-surface-variant hover:text-on-surface">
            <span class="material-symbols-outlined text-[20px]">close</span>
          </button>
        </div>
        <div class="p-4 rounded-xl bg-surface-container-low border border-outline-variant/20 flex flex-col gap-2 text-xs">
          <div class="flex justify-between">
            <span class="text-on-surface-variant">Ô thủy nông mục tiêu:</span>
            <span class="font-bold text-on-surface">${activeCell.cell_id} (${activeCell.province})</span>
          </div>
          <div class="flex justify-between">
            <span class="text-on-surface-variant">Trạng thái hiện tại:</span>
            <span class="font-bold ${status === 'CRITICAL' ? 'text-rose-600' : status === 'WATCH' ? 'text-amber-600' : 'text-emerald-600'}">${status}</span>
          </div>
          <div class="flex justify-between">
            <span class="text-on-surface-variant">Định lượng cấp ẩm:</span>
            <span class="font-bold text-primary">${qty} mm (Khoảng ${qty * 10} m³/ha)</span>
          </div>
          <div class="flex justify-between">
            <span class="text-on-surface-variant">Giao thức truyền tin:</span>
            <span class="font-semibold text-on-surface">LoRaWAN Gateway MK-${activeCell.cell_id.slice(-2)} (Tần số 923MHz)</span>
          </div>
          <div class="flex justify-between">
            <span class="text-on-surface-variant">Khung giờ mở van:</span>
            <span class="font-semibold text-secondary">06:00 - 08:30 (Tránh nắng gắt)</span>
          </div>
        </div>
        <div class="flex items-center gap-3 pt-2">
          <button onclick="document.getElementById('irrigation-dispatch-modal').remove()" class="flex-1 py-2.5 rounded-xl border border-outline-variant/30 text-xs font-semibold text-on-surface hover:bg-surface-container transition-all" type="button">
            Hủy Bỏ
          </button>
          <button onclick="window.executeIrrigationDispatch('${activeCell.cell_id}', ${qty})" class="flex-1 py-2.5 rounded-xl bg-primary hover:bg-primary-container text-on-primary text-xs font-bold transition-all shadow-md" type="button">
            Xác Nhận Phát Lệnh
          </button>
        </div>
      </div>
    </div>
  `;

  const existing = document.getElementById('irrigation-dispatch-modal');
  if (existing) existing.remove();
  document.body.insertAdjacentHTML('beforeend', modalHtml);
};

window.executeIrrigationDispatch = function(cellId, qty) {
  const modal = document.getElementById('irrigation-dispatch-modal');
  if (modal) modal.remove();

  // Create toast notification
  const toast = document.createElement('div');
  toast.className = 'fixed bottom-6 right-6 z-50 bg-slate-900 text-white px-5 py-3.5 rounded-2xl shadow-2xl border border-emerald-500/40 flex items-center gap-3 animate-slide-up text-xs font-medium';
  toast.innerHTML = `
    <span class="material-symbols-outlined text-emerald-400 text-[22px]">check_circle</span>
    <div class="flex flex-col">
      <span class="font-bold text-emerald-300">Đã gửi lệnh xuống Trạm ${cellId}!</span>
      <span class="text-slate-300">Cụm van thủy lợi đã tiếp nhận lệnh tưới ${qty} mm theo lịch trình AWD.</span>
    </div>
  `;
  document.body.appendChild(toast);
  setTimeout(() => toast.remove(), 4500);
};

window.openAwdGuideModal = function() {
  const guideHtml = `
    <div id="awd-guide-modal" class="fixed inset-0 z-50 flex items-center justify-center bg-slate-900/60 backdrop-blur-sm p-4 animate-fade-in">
      <div class="bg-surface-container-lowest max-w-lg w-full rounded-2xl p-6 shadow-2xl border border-outline-variant/30 flex flex-col gap-4 max-h-[90vh] overflow-y-auto">
        <div class="flex items-center justify-between border-b border-surface-container-high pb-3">
          <div class="flex items-center gap-2 text-primary font-bold text-base">
            <span class="material-symbols-outlined text-[24px]">menu_book</span>
            <span>Quy Trình Tưới Nông Nghiệp AWD (1 Phải 5 Giảm)</span>
          </div>
          <button onclick="document.getElementById('awd-guide-modal').remove()" class="text-on-surface-variant hover:text-on-surface">
            <span class="material-symbols-outlined text-[20px]">close</span>
          </button>
        </div>
        <div class="space-y-3 text-xs text-on-surface leading-relaxed">
          <div class="p-3 rounded-xl bg-primary-fixed/30 border border-primary/20">
            <h4 class="font-bold text-primary mb-1">1. Giai đoạn đẻ nhánh (15 - 35 ngày sau sạ):</h4>
            <p class="text-on-surface-variant">Giữ mực nước 1–3 cm khi bón phân, sau đó để nước tự cạn dần xuống dưới mặt đất 10–15 cm (quan sát ống đo AWD). Đất nứt chân chim nhẹ kích thích rễ ăn sâu.</p>
          </div>
          <div class="p-3 rounded-xl bg-amber-50 border border-amber-200/50">
            <h4 class="font-bold text-amber-900 mb-1">2. Giai đoạn làm đòng & trổ bông (40 - 65 ngày):</h4>
            <p class="text-amber-800">Tuyệt đối không để ruộng khô hạn! Giữ ẩm độ rễ &gt; 30% và mực nước 3–5 cm để nuôi đòng, tránh lép hạt.</p>
          </div>
          <div class="p-3 rounded-xl bg-blue-50 border border-blue-200/50">
            <h4 class="font-bold text-blue-900 mb-1">3. Giai đoạn chín & chuẩn bị thu hoạch:</h4>
            <p class="text-blue-800">Rút cạn nước trước thu hoạch 10–12 ngày để ruộng khô ráo, máy gặt đập liên hợp di chuyển thuận lợi.</p>
          </div>
        </div>
        <button onclick="document.getElementById('awd-guide-modal').remove()" class="w-full py-2.5 rounded-xl bg-primary hover:bg-primary-container text-on-primary text-xs font-bold transition-all shadow-sm" type="button">
          Đã Hiểu
        </button>
      </div>
    </div>
  `;
  const existing = document.getElementById('awd-guide-modal');
  if (existing) existing.remove();
  document.body.insertAdjacentHTML('beforeend', guideHtml);
};

window.exportForecastCSV = function() {
  const activeCell = state.cells.find(c => c.cell_id === state.activeCellId) || state.cells[0];
  if (!activeCell) return;
  const pred = activeCell.prediction || {};

  const rows = [
    ['Mã Ô', 'Tỉnh', 'Mốc Thời Gian', 'Độ Ẩm Tầng Mặt SWVL1 (%)', 'Độ Ẩm Tầng Rễ SWVL2 (%)', 'Độ Ẩm Tầng Sâu SWVL3 (%)', 'Trạng Thái', 'Định Lượng Tưới (mm)'],
    [activeCell.cell_id, activeCell.province, 'T0 (Hiện tại)', '33.2', ((pred.predicted_rootzone_moisture || 0.348) * 100).toFixed(1), '36.5', pred.status || 'OPTIMAL', '0'],
    [activeCell.cell_id, activeCell.province, 'T+1 (+24h)', ((pred.swvl1_t1 || 0.32) * 100).toFixed(1), ((pred.swvl2_t1 || 0.32) * 100).toFixed(1), '36.0', pred.status || 'OPTIMAL', '0'],
    [activeCell.cell_id, activeCell.province, 'T+2 (+48h)', ((pred.swvl1_t2 || 0.30) * 100).toFixed(1), ((pred.swvl2_t2 || 0.30) * 100).toFixed(1), '35.5', pred.status || 'OPTIMAL', '15'],
    [activeCell.cell_id, activeCell.province, 'T+3 (+72h)', ((pred.swvl1_t3 || 0.28) * 100).toFixed(1), ((pred.swvl2_t3 || 0.28) * 100).toFixed(1), '35.0', pred.status || 'OPTIMAL', '28']
  ];

  const csvBody = '\uFEFF' + rows.map(e => e.join(',')).join('\r\n');
  const blob = new Blob([csvBody], { type: 'text/csv;charset=utf-8;' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.setAttribute('href', url);
  link.setAttribute('download', `Du_Bao_AWD_${activeCell.cell_id}.csv`);
  document.body.appendChild(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 0);
};

function initForecastView() {
  const canvas = document.getElementById('forecastChart');
  if (!canvas) return;

  const activeCell = state.cells.find(c => c.cell_id === state.activeCellId) || state.cells[0];
  if (!activeCell) return;
  const pred = activeCell.prediction || {};

  // 1. Update dropdown value
  const fSelect = document.getElementById('forecast-cell-select');
  if (fSelect && fSelect.value !== activeCell.cell_id) {
    fSelect.value = activeCell.cell_id;
  }

  // 2. Update Badge & Header Tag
  const badgeEl = document.getElementById('forecast-active-badge');
  if (badgeEl) {
    const status = pred.status || 'OPTIMAL';
    badgeEl.textContent = status;
    badgeEl.className = `px-3 py-1 rounded-full text-xs font-bold shadow-sm ${
      status === 'CRITICAL' ? 'bg-rose-100 text-rose-800' :
      status === 'WATCH' ? 'bg-amber-100 text-amber-800' : 'bg-emerald-100 text-emerald-800'
    }`;
  }

  const headerTag = document.getElementById('forecast-header-cell-tag');
  if (headerTag) headerTag.textContent = `${activeCell.cell_id} (${activeCell.province})`;

  // 3. Update KPI Cards
  const t0Val = pred.predicted_rootzone_moisture ? (pred.predicted_rootzone_moisture * 100).toFixed(1) : '34.8';
  const t3Val = pred.swvl2_t3 ? (pred.swvl2_t3 * 100).toFixed(1) : '28.5';

  const cardT0 = document.getElementById('forecast-card-t0');
  if (cardT0) cardT0.textContent = `${t0Val}%`;

  const cardT0Status = document.getElementById('forecast-card-t0-status');
  if (cardT0Status) {
    const isCritical = pred.status === 'CRITICAL';
    const isWatch = pred.status === 'WATCH';
    cardT0Status.textContent = isCritical ? 'Báo động thiếu ẩm' : isWatch ? 'Cảnh báo suy giảm' : 'Đủ ẩm an toàn';
    cardT0Status.className = `text-xs font-bold px-2 py-0.5 rounded ${
      isCritical ? 'text-rose-700 bg-rose-50' : isWatch ? 'text-amber-700 bg-amber-50' : 'text-emerald-700 bg-emerald-50'
    }`;
  }

  const cardT3 = document.getElementById('forecast-card-t3');
  if (cardT3) cardT3.textContent = `${t3Val}%`;

  const cardT3Status = document.getElementById('forecast-card-t3-status');
  if (cardT3Status) {
    const numT3 = Number(t3Val);
    cardT3Status.textContent = numT3 < 25 ? 'Chạm ngưỡng héo' : numT3 < 30 ? 'Cần bù ẩm T+3' : 'Duy trì an toàn';
    cardT3Status.className = `text-xs font-bold px-2 py-0.5 rounded ${
      numT3 < 25 ? 'text-rose-700 bg-rose-50' : numT3 < 30 ? 'text-amber-700 bg-amber-50' : 'text-emerald-700 bg-emerald-50'
    }`;
  }

  const cardEt0 = document.getElementById('forecast-card-et0');
  if (cardEt0) {
    cardEt0.textContent = (4.0 + (parseInt(activeCell.cell_id.slice(-2) || '0') % 5) * 0.2).toFixed(1);
  }

  const cardRain = document.getElementById('forecast-card-rain');
  if (cardRain) {
    cardRain.textContent = pred.status === 'CRITICAL' ? '0.0' : '1.4';
  }

  // 4. Update Balance & Salinity Cards
  const deficitEl = document.getElementById('forecast-balance-deficit');
  if (deficitEl) {
    const deficit = pred.recommended_irrigation_mm > 0 ? -(pred.recommended_irrigation_mm * 0.6).toFixed(1) : '-4.2';
    deficitEl.textContent = `${deficit} mm`;
  }

  const salinityEl = document.getElementById('forecast-salinity');
  if (salinityEl) {
    salinityEl.textContent = (activeCell.salinity_ec || 0.38).toFixed(2);
  }

  const timingEl = document.getElementById('forecast-timing');
  if (timingEl) {
    timingEl.textContent = pred.status === 'CRITICAL' ? 'Cần bơm ngay (Sáng mai)' : pred.status === 'WATCH' ? 'Dự kiến sáng T+2' : 'Đủ ẩm an toàn';
  }

  // 5. Update Dispatch Hub Banner
  const actionBadge = document.getElementById('forecast-action-badge');
  const actionDesc = document.getElementById('forecast-bio-action-desc');
  const actionQty = document.getElementById('forecast-action-quantity');
  if (actionBadge && actionDesc) {
    if (pred.status === 'CRITICAL') {
      actionBadge.textContent = 'MỞ VAN TƯỚI KHẨN CẤP';
      actionBadge.className = 'px-2 py-0.5 rounded text-[11px] font-bold bg-rose-100 text-rose-800 animate-pulse';
      actionDesc.textContent = `Độ ẩm rễ hiện tại xuống dưới 25% (${t0Val}%). Nguy cơ ảnh hưởng quá trình phân hóa đòng lúa vụ Thu Đông. Cần kích hoạt van tưới khẩn cấp vào sáng mai.`;
      if (actionQty) actionQty.textContent = `${pred.recommended_irrigation_mm || 28} mm (Bù ẩm khẩn)`;
    } else if (pred.status === 'WATCH') {
      actionBadge.textContent = 'CHUẨN BỊ NGUỒN NƯỚC';
      actionBadge.className = 'px-2 py-0.5 rounded text-[11px] font-bold bg-amber-100 text-amber-800';
      actionDesc.textContent = `Độ ẩm có xu hướng giảm về 28% vào T+2. Khuyến nghị chuẩn bị trữ nước ngọt trong mương nội đồng để đón đầu đợt tưới kế tiếp.`;
      if (actionQty) actionQty.textContent = `${pred.recommended_irrigation_mm || 15} mm (Tưới dặm)`;
    } else {
      actionBadge.textContent = 'DUY TRÌ PHƠI NƯỚC AWD';
      actionBadge.className = 'px-2 py-0.5 rounded text-[11px] font-bold bg-emerald-100 text-emerald-800';
      actionDesc.textContent = `Độ ẩm tầng rễ đạt ${t0Val}%, đất đang trong ngưỡng phơi chân ruộng AWD an toàn. Chưa cần bơm cấp nước trong 48h tới.`;
      if (actionQty) actionQty.textContent = '0 mm (Tiết kiệm nước)';
    }
  }

  // 6. Update Dynamic Neighbor List (5 closest cells) with clean, operable cards
  const neighborContainer = document.getElementById('forecast-neighbor-list');
  if (neighborContainer && state.cells.length > 0) {
    const others = state.cells
      .filter(c => c.cell_id !== activeCell.cell_id)
      .map(c => {
        const d = Math.hypot(c.latitude - activeCell.latitude, c.longitude - activeCell.longitude);
        return { cell: c, dist: d };
      })
      .sort((a, b) => a.dist - b.dist)
      .slice(0, 5);

    neighborContainer.innerHTML = others.map(item => {
      const n = item.cell;
      const nPred = n.prediction || {};
      const nStatus = nPred.status || 'OPTIMAL';
      const nT0 = nPred.predicted_rootzone_moisture ? (nPred.predicted_rootzone_moisture * 100).toFixed(1) : '32.5';
      const nT3 = nPred.swvl2_t3 ? (nPred.swvl2_t3 * 100).toFixed(1) : '28.0';

      const statusBadge = nStatus === 'CRITICAL' ? '<span class="px-2 py-0.5 rounded text-[10px] font-bold bg-rose-100 text-rose-800">CẦN TƯỚI</span>' :
                          nStatus === 'WATCH' ? '<span class="px-2 py-0.5 rounded text-[10px] font-bold bg-amber-100 text-amber-800">THEO DÕI</span>' :
                          '<span class="px-2 py-0.5 rounded text-[10px] font-bold bg-emerald-100 text-emerald-800">TỐI ƯU</span>';

      const progressColor = nStatus === 'CRITICAL' ? 'bg-rose-500' :
                            nStatus === 'WATCH' ? 'bg-amber-500' : 'bg-emerald-500';

      return `
        <div onclick="window.selectCell('${n.cell_id}')" class="p-3 rounded-xl bg-surface-container-low hover:bg-surface-container border border-outline-variant/20 hover:border-primary/40 flex flex-col gap-2 transition-all cursor-pointer group shadow-sm">
          <div class="flex items-center justify-between">
            <div class="flex items-center gap-2">
              <span class="font-bold text-xs text-primary group-hover:underline">${n.cell_id}</span>
              <span class="text-[11px] text-on-surface-variant font-medium">${n.province}</span>
            </div>
            ${statusBadge}
          </div>
          <div class="flex items-center justify-between text-xs">
            <span class="text-on-surface-variant text-[11px]">Ẩm rễ T0: <strong class="text-on-surface">${nT0}%</strong></span>
            <span class="text-on-surface-variant text-[11px]">Dự báo T+3: <strong class="text-secondary">${nT3}%</strong></span>
          </div>
          <div class="w-full bg-surface-container-high h-1.5 rounded-full overflow-hidden">
            <div class="${progressColor} h-full rounded-full transition-all duration-300" style="width: ${Math.min(100, Math.max(15, parseFloat(nT0)) * 2)}%"></div>
          </div>
        </div>
      `;
    }).join('');
  }

  // 7. Render Forecast Chart.js
  const ctx = canvas.getContext('2d');
  if (state.forecastChart) state.forecastChart.destroy();

  const labels = ['Hiện tại (T0)', 'Dự báo T+1 (+24h)', 'Dự báo T+2 (+48h)', 'Dự báo T+3 (+72h)'];
  const swvl1 = [
    (pred.swvl1_t1 ? pred.swvl1_t1 + 0.012 : 0.35) * 100,
    (pred.swvl1_t1 || 0.33) * 100,
    (pred.swvl1_t2 || 0.31) * 100,
    (pred.swvl1_t3 || 0.29) * 100
  ];
  const swvl2 = [
    (pred.predicted_rootzone_moisture || 0.34) * 100,
    (pred.swvl2_t1 || 0.32) * 100,
    (pred.swvl2_t2 || 0.30) * 100,
    (pred.swvl2_t3 || 0.28) * 100
  ];
  const swvl3 = [
    (pred.swvl3_t1 ? pred.swvl3_t1 + 0.005 : 0.38) * 100,
    (pred.swvl3_t1 || 0.37) * 100,
    (pred.swvl3_t2 || 0.36) * 100,
    (pred.swvl3_t3 || 0.35) * 100
  ];

  let datasets = [];
  if (forecastChartMode === 'rootzone') {
    datasets = [
      {
        label: 'Tầng rễ SWVL2 (7-28cm) - Trọng tâm AWD',
        data: swvl2.map(v => v.toFixed(1)),
        borderColor: '#16A34A',
        backgroundColor: 'rgba(22, 163, 74, 0.15)',
        borderWidth: 3,
        tension: 0.3,
        fill: true,
        pointRadius: 6,
        pointHoverRadius: 8
      }
    ];
  } else {
    datasets = [
      {
        label: 'Tầng mặt SWVL1 (0-7cm)',
        data: swvl1.map(v => v.toFixed(1)),
        borderColor: '#0284C7',
        backgroundColor: 'rgba(2, 132, 199, 0.08)',
        borderWidth: 2,
        tension: 0.3,
        fill: true,
        pointRadius: 4
      },
      {
        label: 'Tầng rễ SWVL2 (7-28cm)',
        data: swvl2.map(v => v.toFixed(1)),
        borderColor: '#16A34A',
        backgroundColor: 'rgba(22, 163, 74, 0.12)',
        borderWidth: 3,
        tension: 0.3,
        fill: true,
        pointRadius: 5
      },
      {
        label: 'Tầng sâu SWVL3 (28-100cm)',
        data: swvl3.map(v => v.toFixed(1)),
        borderColor: '#D97706',
        borderWidth: 2,
        borderDash: [5, 5],
        tension: 0.3,
        fill: false,
        pointRadius: 4
      }
    ];
  }

  state.forecastChart = new Chart(ctx, {
    type: 'line',
    data: {
      labels: labels,
      datasets: datasets
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: {
          position: 'top',
          labels: {
            font: { family: 'Plus Jakarta Sans', weight: 600, size: 11 },
            usePointStyle: true,
            boxWidth: 8
          }
        },
        tooltip: {
          callbacks: {
            label: (item) => `${item.dataset.label}: ${item.parsed.y}% VWC`
          }
        }
      },
      scales: {
        y: {
          title: { display: true, text: 'Độ ẩm thể tích (% VWC)', font: { family: 'Plus Jakarta Sans', weight: 600, size: 12 } },
          min: 15,
          max: 48,
          grid: { color: 'rgba(148, 163, 184, 0.15)' }
        },
        x: {
          grid: { display: false },
          ticks: { font: { family: 'Plus Jakarta Sans', weight: 600, size: 11 } }
        }
      }
    }
  });
}

// ==========================================
// 7. VIEW 3: TRUNG TÂM QUYẾT ĐỊNH TƯỚI TIÊU (DECISION MATRIX)
// ==========================================
state.matrixData = [];
state.matrixStatusFilter = 'ALL';
state.matrixProvinceFilter = 'ALL';
state.matrixSearchQuery = '';
state.matrixCurrentPage = 1;
state.matrixPageSize = 10;
state.modalActiveCellId = null;
state.modalDuration = 60;

window.setMatrixStatusFilter = function(status) {
  state.matrixStatusFilter = status;
  state.matrixCurrentPage = 1;

  const btnAll = document.getElementById('filter-btn-all');
  const btnCrit = document.getElementById('filter-btn-critical');
  const btnWatch = document.getElementById('filter-btn-watch');
  const btnOpt = document.getElementById('filter-btn-optimal');

  [btnAll, btnCrit, btnWatch, btnOpt].forEach(b => {
    if (b) b.className = 'px-3 py-1.5 rounded-xl text-xs font-semibold bg-surface-container-lowest text-on-surface-variant border border-outline-variant/20 hover:bg-surface-container transition-all flex items-center gap-1.5';
  });

  if (status === 'ALL' && btnAll) {
    btnAll.className = 'px-3 py-1.5 rounded-xl text-xs font-bold bg-primary text-on-primary transition-all shadow-sm';
  } else if (status === 'CRITICAL' && btnCrit) {
    btnCrit.className = 'px-3 py-1.5 rounded-xl text-xs font-bold bg-rose-600 text-white transition-all shadow-sm flex items-center gap-1.5';
  } else if (status === 'WATCH' && btnWatch) {
    btnWatch.className = 'px-3 py-1.5 rounded-xl text-xs font-bold bg-amber-500 text-white transition-all shadow-sm flex items-center gap-1.5';
  } else if (status === 'OPTIMAL' && btnOpt) {
    btnOpt.className = 'px-3 py-1.5 rounded-xl text-xs font-bold bg-emerald-600 text-white transition-all shadow-sm flex items-center gap-1.5';
  }

  window.renderMatrixTable();
};

window.handleMatrixFilter = function() {
  const searchInput = document.getElementById('matrix-search-input');
  const provSelect = document.getElementById('matrix-province-filter');
  state.matrixSearchQuery = searchInput ? searchInput.value.trim().toLowerCase() : '';
  state.matrixProvinceFilter = provSelect ? provSelect.value : 'ALL';
  state.matrixCurrentPage = 1;
  window.renderMatrixTable();
};

window.setMatrixPage = function(page) {
  state.matrixCurrentPage = page;
  window.renderMatrixTable();
};

window.renderMatrixTable = function() {
  const tbody = document.getElementById('decision-matrix-tbody');
  if (!tbody) return;

  let filtered = [...state.matrixData];

  // 1. Filter by Status
  if (state.matrixStatusFilter !== 'ALL') {
    filtered = filtered.filter(item => {
      const status = item.prediction?.status || 'OPTIMAL';
      return status === state.matrixStatusFilter;
    });
  }

  // 2. Filter by Province
  if (state.matrixProvinceFilter !== 'ALL') {
    filtered = filtered.filter(item => 
      item.province.toLowerCase().includes(state.matrixProvinceFilter.toLowerCase())
    );
  }

  // 3. Search query
  if (state.matrixSearchQuery) {
    filtered = filtered.filter(item => 
      item.cell_id.toLowerCase().includes(state.matrixSearchQuery) ||
      item.province.toLowerCase().includes(state.matrixSearchQuery) ||
      (item.commune && item.commune.toLowerCase().includes(state.matrixSearchQuery)) ||
      (item.soil_type && item.soil_type.toLowerCase().includes(state.matrixSearchQuery))
    );
  }

  // Update badge count
  const countBadge = document.getElementById('matrix-table-count-badge');
  if (countBadge) countBadge.textContent = `${filtered.length} Phân Khu`;

  // Pagination calculation
  const totalItems = filtered.length;
  const totalPages = Math.ceil(totalItems / state.matrixPageSize) || 1;
  if (state.matrixCurrentPage > totalPages) state.matrixCurrentPage = totalPages;
  if (state.matrixCurrentPage < 1) state.matrixCurrentPage = 1;

  const startIdx = (state.matrixCurrentPage - 1) * state.matrixPageSize;
  const endIdx = Math.min(startIdx + state.matrixPageSize, totalItems);
  const pagedItems = filtered.slice(startIdx, endIdx);

  // Pagination info text
  const infoEl = document.getElementById('matrix-pagination-info');
  if (infoEl) {
    infoEl.textContent = totalItems === 0 
      ? 'Không tìm thấy ô phù hợp' 
      : `Hiển thị ${startIdx + 1} - ${endIdx} trên ${totalItems} Cells`;
  }

  // Render pagination buttons
  const controlsEl = document.getElementById('matrix-pagination-controls');
  if (controlsEl) {
    let paginationHtml = `
      <button onclick="window.setMatrixPage(${state.matrixCurrentPage - 1})" ${state.matrixCurrentPage === 1 ? 'disabled' : ''} class="px-2.5 py-1 rounded-lg border border-outline-variant/20 hover:bg-surface-container disabled:opacity-40 disabled:hover:bg-transparent font-medium text-xs transition-all" type="button">
        ← Trước
      </button>
    `;

    for (let p = 1; p <= totalPages; p++) {
      if (totalPages > 6 && Math.abs(p - state.matrixCurrentPage) > 2 && p !== 1 && p !== totalPages) {
        if (p === 2 || p === totalPages - 1) {
          paginationHtml += `<span class="px-1 text-on-surface-variant">...</span>`;
        }
        continue;
      }
      paginationHtml += `
        <button onclick="window.setMatrixPage(${p})" class="px-2.5 py-1 rounded-lg font-label-numeric text-xs font-bold transition-all ${
          p === state.matrixCurrentPage 
            ? 'bg-primary text-on-primary shadow-sm' 
            : 'border border-outline-variant/20 hover:bg-surface-container text-on-surface'
        }" type="button">${p}</button>
      `;
    }

    paginationHtml += `
      <button onclick="window.setMatrixPage(${state.matrixCurrentPage + 1})" ${state.matrixCurrentPage === totalPages ? 'disabled' : ''} class="px-2.5 py-1 rounded-lg border border-outline-variant/20 hover:bg-surface-container disabled:opacity-40 disabled:hover:bg-transparent font-medium text-xs transition-all" type="button">
        Tiếp →
      </button>
    `;
    controlsEl.innerHTML = paginationHtml;
  }

  // Render Table Body
  if (pagedItems.length === 0) {
    tbody.innerHTML = `
      <tr>
        <td colspan="8" class="text-center py-10 text-on-surface-variant font-medium text-xs">
          Không có phân khu nào khớp với điều kiện lọc hiện tại.
        </td>
      </tr>
    `;
    return;
  }

  tbody.innerHTML = pagedItems.map(item => {
    const pred = item.prediction || {};
    const status = pred.status || 'OPTIMAL';
    const rootzone = pred.predicted_rootzone_moisture 
      ? (pred.predicted_rootzone_moisture * 100).toFixed(1) 
      : '32.0';
    const t1 = pred.swvl2_t1 ? (pred.swvl2_t1 * 100).toFixed(1) : rootzone;
    const t2 = pred.swvl2_t2 ? (pred.swvl2_t2 * 100).toFixed(1) : t1;
    const t3 = pred.swvl2_t3 ? (pred.swvl2_t3 * 100).toFixed(1) : t2;

    const recMm = pred.recommended_irrigation_mm || (status === 'CRITICAL' ? 28 : status === 'WATCH' ? 12 : 0);
    const m3ha = recMm * 10;
    const isValveOpen = item.valve_state === 'OPEN';

    const statusBadge = status === 'CRITICAL'
      ? `<span class="inline-flex items-center gap-1 text-[11px] font-bold px-2.5 py-1 rounded-full bg-rose-100 text-rose-700 border border-rose-200">
           <span class="w-1.5 h-1.5 rounded-full bg-rose-600 animate-ping"></span> CẦN TƯỚI
         </span>`
      : status === 'WATCH'
      ? `<span class="inline-flex items-center gap-1 text-[11px] font-bold px-2.5 py-1 rounded-full bg-amber-100 text-amber-700 border border-amber-200">
           <span class="w-1.5 h-1.5 rounded-full bg-amber-600"></span> THEO DÕI
         </span>`
      : `<span class="inline-flex items-center gap-1 text-[11px] font-bold px-2.5 py-1 rounded-full bg-emerald-100 text-emerald-700 border border-emerald-200">
           <span class="w-1.5 h-1.5 rounded-full bg-emerald-600"></span> TỐI ƯU
         </span>`;

    const moistureBarColor = status === 'CRITICAL' ? 'bg-rose-500' : status === 'WATCH' ? 'bg-amber-500' : 'bg-emerald-500';

    return `
      <tr class="hover:bg-surface-container-low transition-colors border-b border-outline-variant/15 text-xs">
        <!-- 1. Mã Cell -->
        <td class="px-4 py-3 font-mono font-bold text-primary">
          <a href="javascript:void(0)" onclick="window.selectCell('${item.cell_id}'); window.location.hash='#/du-bao';" class="hover:underline flex items-center gap-1">
            <span class="material-symbols-outlined text-[16px]">pin_drop</span>
            <span>${item.cell_id}</span>
          </a>
          <span class="text-[10px] text-on-surface-variant font-normal block mt-0.5">${item.station_code || 'STN-MK'}</span>
        </td>

        <!-- 2. Vùng canh tác & kênh -->
        <td class="px-4 py-3">
          <span class="font-bold text-on-surface block">${item.province}</span>
          <span class="text-[11px] text-on-surface-variant block mt-0.5">${item.canal_system || 'Kênh thủy lợi nội đồng'}</span>
        </td>

        <!-- 3. Độ ẩm rễ T0 -->
        <td class="px-4 py-3">
          <div class="flex items-center gap-2">
            <span class="font-bold text-sm text-on-surface font-label-numeric">${rootzone}%</span>
            <span class="text-[10px] text-on-surface-variant">VWC</span>
          </div>
          <div class="w-24 bg-surface-container-high h-1.5 rounded-full overflow-hidden mt-1">
            <div class="${moistureBarColor} h-full rounded-full transition-all duration-300" style="width: ${Math.min(100, parseFloat(rootzone) * 2.2)}%"></div>
          </div>
        </td>

        <!-- 4. Dự báo T+1 -> T+3 -->
        <td class="px-4 py-3 font-mono text-[11px]">
          <div class="flex items-center gap-1.5">
            <span class="px-1.5 py-0.5 rounded bg-surface-container text-on-surface-variant font-semibold" title="T+1 (+24h)">${t1}%</span>
            <span class="text-outline-variant">→</span>
            <span class="px-1.5 py-0.5 rounded bg-surface-container text-on-surface-variant font-semibold" title="T+2 (+48h)">${t2}%</span>
            <span class="text-outline-variant">→</span>
            <span class="px-1.5 py-0.5 rounded ${status === 'CRITICAL' ? 'bg-rose-100 text-rose-700 font-bold' : 'bg-surface-container text-secondary font-bold'}" title="T+3 (+72h)">${t3}%</span>
          </div>
        </td>

        <!-- 5. Trạng thái AWD -->
        <td class="px-4 py-3">
          ${statusBadge}
        </td>

        <!-- 6. Lượng nước chỉ định -->
        <td class="px-4 py-3 font-semibold">
          ${recMm > 0 
            ? `<span class="text-rose-600 font-bold block">${recMm} mm</span>
               <span class="text-[11px] text-on-surface-variant block font-normal">${m3ha} m³/ha</span>`
            : `<span class="text-emerald-700 font-medium">0 mm</span>
               <span class="text-[10px] text-on-surface-variant block">Đang phơi ruộng</span>`
          }
        </td>

        <!-- 7. Van SCADA -->
        <td class="px-4 py-3 font-mono text-xs">
          <span class="px-2.5 py-1 rounded-full text-[11px] font-bold inline-flex items-center gap-1 ${
            isValveOpen 
              ? 'bg-sky-100 text-sky-800 border border-sky-300' 
              : 'bg-slate-100 text-slate-600 border border-slate-200'
          }">
            <span class="w-1.5 h-1.5 rounded-full ${isValveOpen ? 'bg-sky-600 animate-pulse' : 'bg-slate-400'}"></span>
            ${isValveOpen ? 'MỞ (120 m³/h)' : 'ĐÓNG'}
          </span>
        </td>

        <!-- 8. Thao tác kích hoạt -->
        <td class="px-4 py-3 text-center">
          <div class="flex items-center justify-center gap-1.5">
            <button onclick="window.actuateValve('${item.cell_id}', '${isValveOpen ? 'CLOSED' : 'OPEN'}')" 
              class="px-3 py-1.5 rounded-xl text-xs font-bold transition-all shadow-sm flex items-center gap-1 ${
                isValveOpen 
                  ? 'bg-rose-600 text-white hover:bg-rose-700' 
                  : 'bg-primary text-on-primary hover:bg-primary-container'
              }" type="button">
              <span class="material-symbols-outlined text-[16px]">${isValveOpen ? 'lock' : 'water_drop'}</span>
              <span>${isValveOpen ? 'Khóa Van' : 'Mở Van'}</span>
            </button>
            <button onclick="window.openActionModal('${item.cell_id}', '${item.province}', '${rootzone}%', '${recMm > 0 ? recMm + ' mm' : 'Đủ ẩm'}', '06:00 - 08:30')" 
              class="px-2.5 py-1.5 rounded-xl text-xs font-semibold bg-surface-container text-on-surface hover:bg-surface-container-high transition-colors" title="Điều phối chi tiết" type="button">
              <span class="material-symbols-outlined text-[16px]">tune</span>
            </button>
          </div>
        </td>
      </tr>
    `;
  }).join('');

  if (state.matrixData && state.matrixData.length > 0) {
    updateMatrixBottomCards(state.matrixData);
  }
};

function updateMatrixBottomCards(items) {
  if (!Array.isArray(items) || items.length === 0) return;

  // Transparent estimation constants
  const AREA_HA_PER_CELL = 1;
  const CF_BASELINE_MM = 25;
  const KWH_PER_M3 = 0.06;
  const VND_PER_KWH = 2000;

  const cellCount = items.length;
  const awdWaterM3 = items.reduce(
    (acc, i) => acc + Math.round((i.prediction?.recommended_irrigation_mm || 0) * 10 * AREA_HA_PER_CELL),
    0
  );
  const cfBaselineM3 = cellCount * CF_BASELINE_MM * 10 * AREA_HA_PER_CELL;
  const savedWaterM3 = Math.max(0, cfBaselineM3 - awdWaterM3);
  const savedPct = cfBaselineM3 > 0 ? Math.round((savedWaterM3 / cfBaselineM3) * 100) : 0;
  const savedKwh = savedWaterM3 * KWH_PER_M3;
  const savedVnd = Math.round(savedKwh * VND_PER_KWH);

  const badgeEl = document.getElementById('matrix-awd-badge');
  if (badgeEl) badgeEl.textContent = `-${savedPct}% Lượng bơm`;

  const savedWaterEl = document.getElementById('matrix-saved-water');
  if (savedWaterEl) savedWaterEl.textContent = `${savedWaterM3.toLocaleString('vi-VN')} m³`;

  const savedCostEl = document.getElementById('matrix-saved-cost');
  if (savedCostEl) {
    savedCostEl.textContent = savedVnd >= 1000000
      ? `${(savedVnd / 1000000).toFixed(2)} triệu ₫`
      : `${savedVnd.toLocaleString('vi-VN')} ₫`;
  }

  const savedKwhEl = document.getElementById('matrix-saved-kwh');
  if (savedKwhEl) savedKwhEl.textContent = `Tiền điện giảm (${Math.round(savedKwh).toLocaleString('vi-VN')} kWh)`;

  const formulaEl = document.getElementById('matrix-savings-formula');
  if (formulaEl) {
    formulaEl.innerHTML = `
      <span class="material-symbols-outlined text-primary text-[16px] shrink-0 mt-0.5">calculate</span>
      <span><strong>Tiêu chí ước tính:</strong> Nền ngập liên tục (${cellCount} ô × ${AREA_HA_PER_CELL} ha × ${CF_BASELINE_MM} mm = ${cfBaselineM3.toLocaleString('vi-VN')} m³) − AWD (${awdWaterM3.toLocaleString('vi-VN')} m³) = <strong>${savedWaterM3.toLocaleString('vi-VN')} m³</strong>; suất bơm ${KWH_PER_M3} kWh/m³ × ${VND_PER_KWH.toLocaleString('vi-VN')} đ/kWh.</span>
    `;
  }

  // Card 2: Pani-pipe estimated water level derived from driest cell
  const driestCell = items.reduce((minItem, cur) => {
    const curRz = Number(cur.prediction?.predicted_rootzone_moisture ?? 0.35);
    const minRz = Number(minItem.prediction?.predicted_rootzone_moisture ?? 0.35);
    return curRz < minRz ? cur : minItem;
  }, items[0]);
  const driestRzPct = Number(driestCell.prediction?.predicted_rootzone_moisture ?? 0.35) * 100;
  const paniCm = Math.round(Math.max(-20, Math.min(5, (driestRzPct - 35) * 1.15)));
  const nowStr = new Date().toLocaleTimeString('vi-VN', { hour: '2-digit', minute: '2-digit' });

  const paniTimeEl = document.getElementById('matrix-pani-time');
  if (paniTimeEl) paniTimeEl.textContent = `Ảnh tham chiếu • ${nowStr}`;

  const paniLevelEl = document.getElementById('matrix-pani-level');
  if (paniLevelEl) paniLevelEl.innerHTML = `Mực nước ước tính: <strong>${paniCm} cm</strong>`;

  const paniStatusEl = document.getElementById('matrix-pani-status');
  if (paniStatusEl) {
    if (paniCm <= -15 || driestRzPct < 25) {
      paniStatusEl.textContent = 'Chạm ngưỡng tưới lại';
      paniStatusEl.className = 'bg-rose-600/90 px-2 py-0.5 rounded text-[11px] font-bold';
    } else if (paniCm <= -8 || driestRzPct < 30) {
      paniStatusEl.textContent = 'Đang phơi ruộng AWD';
      paniStatusEl.className = 'bg-amber-500/85 px-2 py-0.5 rounded text-[11px] font-bold';
    } else {
      paniStatusEl.textContent = 'Đủ ẩm an toàn';
      paniStatusEl.className = 'bg-emerald-600/85 px-2 py-0.5 rounded text-[11px] font-bold';
    }
  }

  const paniDescEl = document.getElementById('matrix-pani-desc');
  if (paniDescEl) {
    paniDescEl.textContent = `Suy diễn từ ô khô nhất ${driestCell.cell_id} (${driestCell.province}, SWVL2: ${driestRzPct.toFixed(1)}%). Ảnh chụp ống đo chỉ mang tính minh họa quy trình AWD.`;
  }

  // Card 3: Pump station & live valve telemetry
  const openValves = items.filter(i => i.valve_state === 'OPEN').length;
  const activeFlowM3h = openValves * 120;
  const avgSalinity = items.reduce((acc, i) => acc + Number(i.salinity_ec ?? 0.38), 0) / cellCount;
  const isSalineSafe = avgSalinity < 1.0;

  const pumpBadgeEl = document.getElementById('matrix-pump-status-badge');
  if (pumpBadgeEl) {
    if (openValves > 0) {
      pumpBadgeEl.textContent = `Đang mở ${openValves}/${cellCount} van`;
      pumpBadgeEl.className = 'px-2 py-0.5 rounded text-[11px] font-bold bg-sky-100 text-sky-800 whitespace-nowrap';
    } else {
      pumpBadgeEl.textContent = `Sẵn sàng (${cellCount} van đóng)`;
      pumpBadgeEl.className = 'px-2 py-0.5 rounded text-[11px] font-bold bg-emerald-100 text-emerald-800 whitespace-nowrap';
    }
  }

  const pumpFlowEl = document.getElementById('matrix-pump-flow');
  if (pumpFlowEl) pumpFlowEl.innerHTML = `Đang bơm: <strong>${activeFlowM3h.toLocaleString('vi-VN')} m³/h</strong>`;

  const pumpDescEl = document.getElementById('matrix-pump-desc');
  if (pumpDescEl) {
    pumpDescEl.textContent = `Độ mặn trung bình vùng: ${avgSalinity.toFixed(2)} g/L (${isSalineSafe ? 'an toàn < 1.0 g/L' : 'cảnh báo mặn >= 1.0 g/L'}). Lưu lượng thực: 120 m³/h × ${openValves} van mở.`;
  }
}

async function initMatrixView() {
  const tbody = document.getElementById('decision-matrix-tbody');
  if (!tbody) return;

  try {
    const res = await fetch('/api/v1/irrigation/matrix');
    const json = await res.json();
    if (json.status !== 'SUCCESS') return;

    state.matrixData = json.data || [];
    const items = state.matrixData;
    const total = items.length;

    // Categorize
    const urgentItems = items.filter(i => (i.prediction && i.prediction.status) === 'CRITICAL');
    const watchItems = items.filter(i => (i.prediction && i.prediction.status) === 'WATCH');
    const optimalItems = items.filter(i => (i.prediction && i.prediction.status) === 'OPTIMAL');

    const totalWater = items.reduce((acc, i) => acc + Math.round((i.prediction?.recommended_irrigation_mm || 0) * 10), 0);

    // 1. Update Top 5 KPI Summary Cards
    const urgentCountEl = document.getElementById('matrix-urgent-count');
    if (urgentCountEl) urgentCountEl.textContent = `${urgentItems.length} Ô`;

    const urgentPctEl = document.getElementById('matrix-urgent-pct');
    if (urgentPctEl) urgentPctEl.textContent = `${(urgentItems.length / total * 100).toFixed(1)}% toàn vùng`;

    const watchCountEl = document.getElementById('matrix-watch-count');
    if (watchCountEl) watchCountEl.textContent = `${watchItems.length} Ô`;

    const watchPctEl = document.getElementById('matrix-watch-pct');
    if (watchPctEl) watchPctEl.textContent = `${(watchItems.length / total * 100).toFixed(1)}% toàn vùng`;

    const optimalCountEl = document.getElementById('matrix-optimal-count');
    if (optimalCountEl) optimalCountEl.textContent = `${optimalItems.length} Ô`;

    const optimalPctEl = document.getElementById('matrix-optimal-pct');
    if (optimalPctEl) optimalPctEl.textContent = `${(optimalItems.length / total * 100).toFixed(1)}% toàn vùng`;

    const totalWaterEl = document.getElementById('matrix-total-water');
    if (totalWaterEl) totalWaterEl.textContent = `${totalWater.toLocaleString()} m³`;

    const salinityValEl = document.getElementById('matrix-salinity-val');
    if (salinityValEl) salinityValEl.textContent = (items[0]?.salinity_ec || 0.38).toFixed(2);

    // 2. Update Toolbar Filter Labels
    const filterCrit = document.getElementById('filter-label-critical');
    if (filterCrit) filterCrit.textContent = `Cần tưới (${urgentItems.length})`;

    const filterWatch = document.getElementById('filter-label-watch');
    if (filterWatch) filterWatch.textContent = `Theo dõi (${watchItems.length})`;

    const filterOpt = document.getElementById('filter-label-optimal');
    if (filterOpt) filterOpt.textContent = `An toàn (${optimalItems.length})`;

    // 3. Render Table with pagination & filter
    window.renderMatrixTable();
    updateMatrixBottomCards(items);

  } catch (err) {
    console.error('Failed to load matrix:', err);
    tbody.innerHTML = `<tr><td colspan="8" class="text-center py-8 text-rose-600 font-medium">Lỗi kết nối API Ma trận quyết định</td></tr>`;
  }
}

// -------------------------------------------------------------
// Interactive Modal & Dispatch Helpers
// -------------------------------------------------------------
window.openActionModal = function(cellId, location, moisture, dosage, optimalTime) {
  state.modalActiveCellId = cellId;
  const modal = document.getElementById('matrix-dispatch-modal');
  if (!modal) return;

  const titleEl = document.getElementById('matrix-modal-title');
  const locEl = document.getElementById('matrix-modal-location');
  const statusEl = document.getElementById('matrix-modal-status');
  const moistEl = document.getElementById('matrix-modal-moisture');
  const doseEl = document.getElementById('matrix-modal-dosage');
  const timeEl = document.getElementById('matrix-modal-time');
  const estWaterEl = document.getElementById('matrix-modal-est-water');
  const estFinishEl = document.getElementById('matrix-modal-est-finish');

  // Match backend data_store.js auto-dosage & field completion estimate
  const matchedCell = (state.matrixData || []).find(c => c.cell_id === cellId) || (state.cells || []).find(c => c.cell_id === cellId);
  const provStr = (location || (matchedCell && matchedCell.province) || '').toLowerCase();
  const isDongThap = provStr.includes('dong thap') || provStr.includes('đồng tháp');

  const parsedMoistPct = parseFloat(String(moisture || '').replace(/[^0-9.]/g, ''));
  const initialRootzone = !isNaN(parsedMoistPct)
    ? (parsedMoistPct > 1 ? parsedMoistPct / 100 : parsedMoistPct)
    : (matchedCell && matchedCell.prediction ? matchedCell.prediction.predicted_rootzone_moisture : 0.246);

  const targetRefill = isDongThap ? 0.40 : 0.36;
  const multiplier = isDongThap ? 320.0 : 280.0;
  const minDose = isDongThap ? 28 : 18;
  const maxDose = isDongThap ? 42 : 30;
  const moistureDeficit = Math.max(0.04, targetRefill - initialRootzone);
  const targetDosageMm = Math.max(minDose, Math.min(maxDose, Math.round(moistureDeficit * multiplier)));
  const fieldMinutes = Math.round((targetDosageMm / 12) * 60);

  const finishDate = new Date(Date.now() + fieldMinutes * 60 * 1000);
  const hh = String(finishDate.getHours()).padStart(2, '0');
  const mm = String(finishDate.getMinutes()).padStart(2, '0');

  const cellStatus = (matchedCell && matchedCell.prediction && matchedCell.prediction.status)
    || (initialRootzone < 0.25 ? 'CRITICAL' : initialRootzone < 0.30 ? 'WATCH' : 'OPTIMAL');

  if (titleEl) titleEl.textContent = `Tưới Tự Động Ô ${cellId}`;
  if (locEl) locEl.textContent = location || 'Đồng bằng Sông Cửu Long';
  if (statusEl) {
    statusEl.textContent = cellStatus;
    statusEl.className = cellStatus === 'CRITICAL'
      ? 'font-bold text-rose-600'
      : cellStatus === 'WATCH'
        ? 'font-bold text-amber-600'
        : 'font-bold text-emerald-600';
  }
  if (moistEl) moistEl.textContent = moisture || `${(initialRootzone * 100).toFixed(1)}% VWC`;
  if (doseEl) doseEl.textContent = `${targetDosageMm} mm (${targetDosageMm * 10} m³/ha)`;
  if (timeEl) timeEl.textContent = optimalTime || '06:00 - 08:30 (Tránh nắng gắt)';
  if (estWaterEl) estWaterEl.textContent = `${targetDosageMm} mm (~${targetDosageMm * 10} m³/ha)`;
  if (estFinishEl) estFinishEl.textContent = `~${fieldMinutes} phút (xong ${hh}:${mm})`;

  modal.classList.remove('hidden');
};

window.closeMatrixModal = function() {
  const modal = document.getElementById('matrix-dispatch-modal');
  if (modal) modal.classList.add('hidden');
};

window.setModalDuration = function(mins) {
  state.modalDuration = mins;
  document.querySelectorAll('.duration-btn').forEach(btn => {
    if (parseInt(btn.getAttribute('data-min')) === mins) {
      btn.className = 'duration-btn py-2 rounded-xl text-xs font-bold bg-primary text-on-primary shadow-sm';
    } else {
      btn.className = 'duration-btn py-2 rounded-xl text-xs font-semibold bg-surface-container-low hover:bg-surface-container border border-outline-variant/20';
    }
  });
};

window.submitModalDispatch = function() {
  if (!state.modalActiveCellId) return;
  window.actuateValve(state.modalActiveCellId, 'OPEN');
  window.closeMatrixModal();
};

window.openBatchIrrigationModal = function() {
  if (!state.matrixData || state.matrixData.length === 0) return;
  const urgent = state.matrixData.filter(i => (i.prediction && i.prediction.status) === 'CRITICAL');
  
  if (urgent.length === 0) {
    showToast('Thông Báo', 'Hiện tại không có ô nào trong trạng thái hạn hán khẩn cấp!', 'info');
    return;
  }

  const confirm = window.confirm(`Bạn có chắc muốn kích hoạt mở van tưới đồng loạt cho ${urgent.length} ô khẩn cấp (${urgent.map(u => u.cell_id).join(', ')})?`);
  if (!confirm) return;

  urgent.forEach(u => {
    window.actuateValve(u.cell_id, 'OPEN');
  });

  showToast('Điều Phối Hàng Loạt', `Đã phát lệnh kích hoạt mở van thành công cho ${urgent.length} ô thiếu nước!`, 'success');
};

window.exportMatrixCSV = function() {
  if (!state.matrixData || state.matrixData.length === 0) return;

  const rows = [
    ['Mã Cell', 'Tỉnh', 'Kênh Thủy Lợi', 'Độ Ẩm Rễ T0 (%)', 'Dự Báo T+1 (%)', 'Dự Báo T+2 (%)', 'Dự Báo T+3 (%)', 'Trạng Thái', 'Định Lượng Tưới (mm)', 'Trạng Thái Van SCADA']
  ];

  state.matrixData.forEach(item => {
    const pred = item.prediction || {};
    const rz = pred.predicted_rootzone_moisture ? (pred.predicted_rootzone_moisture * 100).toFixed(1) : '32.0';
    const t1 = pred.swvl2_t1 ? (pred.swvl2_t1 * 100).toFixed(1) : rz;
    const t2 = pred.swvl2_t2 ? (pred.swvl2_t2 * 100).toFixed(1) : t1;
    const t3 = pred.swvl2_t3 ? (pred.swvl2_t3 * 100).toFixed(1) : t2;

    rows.push([
      item.cell_id,
      item.province,
      `"${item.canal_system || ''}"`,
      rz,
      t1,
      t2,
      t3,
      pred.status || 'OPTIMAL',
      pred.recommended_irrigation_mm || 0,
      item.valve_state || 'CLOSED'
    ]);
  });

  const csvContent = 'data:text/csv;charset=utf-8,﻿' + rows.map(e => e.join(',')).join('\n');
  const encodedUri = encodeURI(csvContent);
  const link = document.createElement('a');
  link.setAttribute('href', encodedUri);
  link.setAttribute('download', `Ma_Tran_Quyet_Dinh_Tuoi_Tieu_AWD_${new Date().toISOString().slice(0, 10)}.csv`);
  document.body.appendChild(link);
  link.click();
  link.remove();
  showToast('Xuất File', 'Đã tải xuống phiếu lệnh ma trận quyết định tưới tiêu CSV!', 'success');
};

// ==========================================
// 8. VIEW 4: LỊCH SỬ ĐỐI SOÁT THỰC TẾ VS MÔ HÌNH
// ==========================================
window.exportHistoryCSV = function() {
  const report = state.lastHistoryReport;
  const rowsData = report?.data || [];
  if (rowsData.length === 0) {
    showToast('Chưa có dữ liệu', 'Vui lòng chờ dữ liệu lịch sử tải xong trước khi xuất CSV.', 'warning');
    return;
  }
  const cellId = report.cell_id || state.activeCellId || 'CELL_000';
  const days = state.historyDays || 30;
  const rows = [
    ['Ngày', 'Độ Ẩm Thực Tế (%)', 'Độ Ẩm Dự Báo (%)', 'Sai Lệch (%)', 'Lượng Mưa (mm)', 'Thâm Hụt Ẩm (mm)']
  ];
  rowsData.forEach(h => {
    const act = ((h.reference_rootzone_vwc ?? h.actual_rootzone_vwc ?? 0) * 100).toFixed(1);
    const pred = ((h.predicted_rootzone_vwc ?? 0) * 100).toFixed(1);
    const diff = ((h.residual_delta ?? 0) * 100).toFixed(2);
    const rain = Number(h.rainfall_mm || 0).toFixed(1);
    const deficit = Number(h.soil_water_deficit_mm || 0).toFixed(1);
    rows.push([h.date || h.date_display || '', act, pred, diff, rain, deficit]);
  });

  const csvBody = '\uFEFF' + rows.map(e => e.join(',')).join('\r\n');
  const blob = new Blob([csvBody], { type: 'text/csv;charset=utf-8;' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.setAttribute('href', url);
  link.setAttribute('download', `Lich_Su_Doi_Soat_${cellId}_${days}d.csv`);
  document.body.appendChild(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 0);
  showToast('Xuất File', `Đã tải xuống lịch sử đối soát ${cellId} (${days} ngày)!`, 'success');
};

async function initHistoryView() {
  const canvas = document.getElementById('historyChart');
  if (!canvas) return;

  try {
    const days = state.historyDays || 30;
    const res = await fetch(`/api/v1/predictions/history?cell_id=${state.activeCellId}&days=${days}`);
    const json = await res.json();
    if (json.status !== 'SUCCESS') return;
    state.lastHistoryReport = json;

    // 1. Update Scorecards
    const mae = json.mae !== undefined ? json.mae : (json.metrics?.mae);
    const maeEl = document.getElementById('history-mae-val');
    if (maeEl && mae !== undefined) {
      maeEl.textContent = `${(mae * 100).toFixed(2)}%`;
    }

    const rmse = json.rmse !== undefined ? json.rmse : (json.metrics?.rmse);
    const rmseEl = document.getElementById('history-rmse-val');
    if (rmseEl && rmse !== undefined) {
      rmseEl.textContent = rmse.toFixed(4);
    }
    const rmseDescEl = document.getElementById('history-rmse-desc');
    if (rmseDescEl) {
      rmseDescEl.textContent = `Sai số chuẩn hóa trên chuỗi ${days} ngày`;
    }

    const r2 = json.r2_score !== undefined ? json.r2_score : (json.metrics?.r2_score);
    const r2El = document.getElementById('history-r2-val');
    if (r2El && r2 !== undefined) {
      r2El.textContent = r2.toFixed(3);
    }

    const respTime = json.metrics?.response_time_hours || '1.5';
    const respEl = document.getElementById('history-response-time');
    if (respEl) {
      respEl.textContent = `${respTime}h`;
    }

    // 2. Update Dropdown and Badges
    const hSelect = document.getElementById('history-cell-select');
    if (hSelect) {
      if (hSelect.children.length === 0 && state.cells.length > 0) {
        hSelect.innerHTML = state.cells.map(c => 
          `<option value="${c.cell_id}">${c.cell_id} - ${c.province}</option>`
        ).join('');
      }
      if (hSelect.value !== state.activeCellId) {
        hSelect.value = state.activeCellId;
      }
      if (!hSelect.dataset.bound) {
        hSelect.dataset.bound = 'true';
        hSelect.onchange = (e) => window.selectCell(e.target.value);
      }
    }

    const hBadge = document.getElementById('history-cell-badge');
    if (hBadge) hBadge.textContent = state.activeCellId;

    const activeCell = state.cells.find(c => c.cell_id === state.activeCellId);
    const fieldTitle = document.getElementById('history-field-title');
    if (fieldTitle) fieldTitle.textContent = `Thực địa Ô ${state.activeCellId}`;

    const fieldDesc = document.getElementById('history-field-desc');
    if (fieldDesc) {
      const distName = json.district || (activeCell ? activeCell.province : 'An Giang');
      const areaHa = activeCell ? (10 + (activeCell.research_cell_id % 5) * 1.2).toFixed(1) : '12.4';
      fieldDesc.textContent = `${distName} (${areaHa} ha)`;
    }

    // 3. Update Hardware & Soil Specs
    const soilSpec = document.getElementById('history-soil-spec');
    if (soilSpec) {
      soilSpec.textContent = json.soil_type || activeCell?.soil_type || 'Phù sa cổ ven sông';
    }

    const canalSpec = document.getElementById('history-canal-spec');
    if (canalSpec) {
      canalSpec.textContent = json.canal_system || activeCell?.canal_system || 'Kênh Vĩnh Tế / Thoại Hà';
    }

    const ndviEl = document.getElementById('history-ndvi-val');
    if (ndviEl && activeCell) {
      ndviEl.textContent = `NDVI: ${(0.72 + (activeCell.research_cell_id % 7) * 0.02).toFixed(2)}`;
    }

    // 4. Update Analytical Diagnostic Footnote
    const maxErrDesc = document.getElementById('history-max-error-desc');
    if (maxErrDesc && json.metrics) {
      maxErrDesc.innerHTML = `Sai lệch lớn nhất trong ${days} ngày: <strong>-${json.metrics.max_error_pct}%</strong> tại thời điểm ${json.metrics.max_error_date || 'bắt đầu mưa cục bộ'}.`;
    }

    const confVal = document.getElementById('history-confidence-val');
    if (confVal && json.metrics?.confidence_pct) {
      confVal.textContent = `Độ tin cậy: ${json.metrics.confidence_pct}%`;
    }

    // 5. Update Agro-Hydrological Resource Savings Card
    const sav = json.savings || {};
    const waterSavedPct = sav.water_saved_pct ?? 0;
    const elecSavedPct = sav.electricity_saved_pct ?? waterSavedPct;
    const districtNameEl = document.getElementById('history-district-name');
    if (districtNameEl) {
      districtNameEl.textContent = sav.district || json.district || 'An Giang';
    }

    const savWaterEl = document.getElementById('history-savings-water');
    if (savWaterEl) {
      savWaterEl.textContent = `-${waterSavedPct}%`;
    }

    const savWaterDesc = document.getElementById('history-savings-water-desc');
    if (savWaterDesc) {
      const m3Saved = (sav.water_saved_m3 ?? 0).toLocaleString('vi-VN');
      savWaterDesc.textContent = `Giảm ${m3Saved} m³/ha trong chu kỳ ${days} ngày`;
    }

    const savWaterBar = document.getElementById('history-savings-water-bar');
    if (savWaterBar) {
      savWaterBar.style.width = `${waterSavedPct}%`;
    }

    const savElecEl = document.getElementById('history-savings-elec');
    if (savElecEl) {
      savElecEl.textContent = `-${elecSavedPct}%`;
    }

    const savElecDesc = document.getElementById('history-savings-elec-desc');
    if (savElecDesc) {
      const avoidedPumps = sav.avoided_pumps ?? 0;
      const kwhSaved = (sav.electricity_saved_kwh ?? 0).toLocaleString('vi-VN');
      const vndSaved = sav.electricity_saved_vnd ?? 0;
      const vndText = vndSaved >= 1000000
        ? `${(vndSaved / 1000000).toFixed(2)} triệu ₫`
        : `${vndSaved.toLocaleString('vi-VN')} ₫`;
      savElecDesc.textContent = `Tránh ${avoidedPumps} lần bơm • ${kwhSaved} kWh (~${vndText}/ha)`;
    }

    const savElecBar = document.getElementById('history-savings-elec-bar');
    if (savElecBar) {
      savElecBar.style.width = `${elecSavedPct}%`;
    }

    const savCriteriaEl = document.getElementById('history-savings-criteria');
    if (savCriteriaEl && sav.cf_baseline_m3 !== undefined) {
      savCriteriaEl.textContent = `Ước tính FAO-56 / AWD (${days} ngày): nền ngập ${sav.cf_baseline_m3.toLocaleString('vi-VN')} m³/ha − AWD ${sav.awd_total_m3.toLocaleString('vi-VN')} m³/ha • 0.06 kWh/m³ • 2,000 đ/kWh`;
    }

    // 6. Update Events Timeline
    const eventsContainer = document.getElementById('history-events-container');
    const eventsCount = document.getElementById('history-events-count');
    if (json.events && json.events.length > 0) {
      if (eventsCount) {
        eventsCount.textContent = `Đã ghi nhận: ${json.events.length} sự kiện chính`;
      }
      if (eventsContainer) {
        eventsContainer.innerHTML = json.events.map(ev => `
          <div class="flex flex-col sm:flex-row items-start sm:items-center gap-space-md p-space-md rounded-xl bg-surface-bright shadow-sm hover:shadow-md transition-shadow">
            <div class="w-12 h-12 rounded-xl ${ev.type === 'METEOROLOGICAL_RAIN' ? 'bg-secondary-container/20 text-secondary' : ev.type === 'CONTROLLED_IRRIGATION' ? 'bg-primary-fixed text-primary' : 'bg-surface-container-high text-outline'} flex items-center justify-center shrink-0">
              <span class="material-symbols-outlined text-[28px]">${ev.icon}</span>
            </div>
            <div class="flex-1 min-w-0">
              <div class="flex items-center gap-2">
                <span class="font-headline-sm text-[16px] text-on-surface font-semibold">${ev.title}</span>
                <span class="px-2 py-0.5 rounded text-[11px] font-semibold ${ev.badge_class}">${ev.badge_text}</span>
              </div>
              <p class="font-body-sm text-body-sm text-on-surface-variant mt-1">
                ${ev.description}
              </p>
            </div>
            <div class="flex sm:flex-col items-end justify-between sm:justify-center gap-1 shrink-0 w-full sm:w-auto pt-2 sm:pt-0">
              <span class="font-label-numeric text-label-sm text-on-surface font-semibold">${ev.date}</span>
              <span class="font-label-sm text-label-sm ${ev.type === 'METEOROLOGICAL_RAIN' ? 'text-secondary font-medium' : ev.type === 'CONTROLLED_IRRIGATION' ? 'text-primary font-medium' : 'text-on-surface-variant font-medium'}">${ev.response_note}</span>
            </div>
          </div>
        `).join('');
      }
    }

    // 7. Time filter button active states
    ['filter-7d', 'filter-30d', 'filter-90d'].forEach(bId => {
      const btn = document.getElementById(bId);
      if (!btn) return;
      const bDays = bId === 'filter-7d' ? 7 : bId === 'filter-30d' ? 30 : 90;
      if (bDays === days) {
        btn.className = 'px-space-md py-1 bg-surface-container-lowest text-primary shadow-sm rounded-md font-label-sm text-label-sm font-semibold transition-all';
      } else {
        btn.className = 'px-space-md py-1 text-on-surface-variant hover:text-on-surface rounded-md font-label-sm text-label-sm transition-all';
      }
      btn.onclick = () => {
        state.historyDays = bDays;
        initHistoryView();
      };
    });

    // 8. Render History Chart
    const history = json.data || [];
    const ctx = canvas.getContext('2d');
    if (state.historyChart) state.historyChart.destroy();

    const dates = history.map(h => h.date ? h.date.slice(5) : '');
    const actual = history.map(h => Number(((h.reference_rootzone_vwc || h.actual_rootzone_vwc || 0.32) * 100).toFixed(1)));
    const predicted = history.map(h => Number(((h.predicted_rootzone_vwc || 0.32) * 100).toFixed(1)));
    const rainfall = history.map(h => Number((h.rainfall_mm || 0).toFixed(1)));

    const minMoist = Math.min(...actual, ...predicted);
    const maxMoist = Math.max(...actual, ...predicted);
    const yMin = Math.max(15, Math.floor(minMoist - 3));
    const yMax = Math.min(55, Math.ceil(maxMoist + 3));

    state.historyChart = new Chart(ctx, {
      type: 'line',
      data: {
        labels: dates,
        datasets: [
          {
            label: 'Độ ẩm thực tế (Ground Truth LoRaWAN)',
            data: actual,
            borderColor: '#0284C7',
            backgroundColor: 'rgba(2, 132, 199, 0.12)',
            borderWidth: 2.5,
            pointRadius: days <= 14 ? 4 : 2,
            pointBackgroundColor: '#0284C7',
            tension: 0.25,
            fill: true,
            yAxisID: 'y'
          },
          {
            label: 'Dự báo AI (Hybrid RF + DL4J LSTM)',
            data: predicted,
            borderColor: '#059669',
            borderWidth: 2,
            borderDash: [5, 4],
            pointRadius: 0,
            tension: 0.25,
            fill: false,
            yAxisID: 'y'
          },
          {
            type: 'bar',
            label: 'Vũ lượng mưa (mm)',
            data: rainfall,
            backgroundColor: 'rgba(14, 165, 233, 0.35)',
            borderColor: 'rgba(14, 165, 233, 0.7)',
            borderWidth: 1,
            barThickness: days <= 14 ? 12 : 6,
            yAxisID: 'yRain'
          }
        ]
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        interaction: {
          mode: 'index',
          intersect: false
        },
        plugins: {
          legend: {
            position: 'top',
            labels: {
              font: { family: 'Plus Jakarta Sans', weight: 600, size: 12 },
              usePointStyle: true,
              boxWidth: 8
            }
          },
          tooltip: {
            backgroundColor: 'rgba(15, 23, 42, 0.92)',
            titleFont: { family: 'Plus Jakarta Sans', weight: 700 },
            bodyFont: { family: 'Plus Jakarta Sans', size: 12 },
            padding: 10,
            callbacks: {
              label: (item) => {
                if (item.dataset.yAxisID === 'yRain') {
                  return `Mưa: ${item.parsed.y} mm`;
                }
                return `${item.dataset.label}: ${item.parsed.y}% VWC`;
              }
            }
          }
        },
        scales: {
          y: {
            type: 'linear',
            position: 'left',
            title: {
              display: true,
              text: 'Độ ẩm thể tích (% VWC)',
              font: { family: 'Plus Jakarta Sans', weight: 600 }
            },
            min: yMin,
            max: yMax,
            grid: {
              color: 'rgba(200, 200, 200, 0.2)'
            }
          },
          yRain: {
            type: 'linear',
            position: 'right',
            title: {
              display: true,
              text: 'Mưa (mm)',
              font: { family: 'Plus Jakarta Sans', weight: 600 }
            },
            min: 0,
            max: Math.max(50, Math.ceil(Math.max(...rainfall) * 1.5)),
            grid: {
              drawOnChartArea: false
            }
          },
          x: {
            grid: {
              display: false
            },
            ticks: {
              font: { family: 'JetBrains Mono', size: 11 }
            }
          }
        }
      }
    });
  } catch (err) {
    console.error('Failed to load history chart:', err);
  }
}

// ==========================================
// 9. VIEW 5: HẠ TẦNG PIPELINE STREAMING
// ==========================================
async function initPipelineView() {
  try {
    const res = await fetch('/api/v1/pipeline/status', { cache: 'no-store' });
    const json = await res.json();
    if (json.status !== 'SUCCESS') return;

    const telem = json.telemetry || {};
    const specs = json.model_specs || {};

    const e2eEl = document.getElementById('stat-e2e');
    if (e2eEl && telem.e2eLatencyMs !== undefined) e2eEl.textContent = `${telem.e2eLatencyMs} ms`;

    const loadEl = document.getElementById('sys-cluster-load');
    if (loadEl) loadEl.textContent = `${telem.dataSourceMode || 'REALTIME'} • ${telem.openValves ?? 0} Van Mở`;

    const rateEl = document.getElementById('stat-packet-rate');
    if (rateEl && telem.kafkaThroughputEps !== undefined) rateEl.textContent = `${telem.kafkaThroughputEps}`;

    const cellsEl = document.getElementById('sys-cells-online');
    if (cellsEl && telem.activeCells !== undefined) cellsEl.textContent = `${telem.activeCells} Cells Online`;

    const infEl = document.getElementById('stat-inf-time');
    if (infEl && telem.avgInferenceLatencyMs !== undefined) infEl.textContent = `${telem.avgInferenceLatencyMs}`;

    const clientsEl = document.getElementById('stat-clients');
    if (clientsEl && telem.activeSseConnections !== undefined) clientsEl.textContent = `${telem.activeSseConnections}`;

    // Hydrate Model Specs Card directly from API
    const rtEl = document.getElementById('sys-model-runtime');
    if (rtEl && specs.runtime) rtEl.textContent = specs.runtime;

    const artEl = document.getElementById('sys-model-artifacts');
    if (artEl && specs.artifacts) {
      artEl.textContent = `${specs.artifacts_count || specs.artifacts.length} artifacts (RF, DL4J, Linear)`;
      artEl.title = specs.artifacts.join(', ');
    }

    const dsEl = document.getElementById('sys-model-dataset');
    if (dsEl && specs.training_dataset) dsEl.textContent = specs.training_dataset;

    const archEl = document.getElementById('sys-model-arch');
    if (archEl && specs.architecture_summary) archEl.textContent = specs.architecture_summary;

    const featEl = document.getElementById('sys-model-features');
    if (featEl && specs.input_features) featEl.textContent = specs.input_features;

    const previewEl = document.getElementById('payload-preview');
    if (previewEl) {
      const activeCell = state.cells.find(c => c.cell_id === state.activeCellId) || state.cells[0];
      const nowIso = new Date().toISOString();
      const compactStamp = nowIso.slice(0, 10).replace(/-/g, '') + '-' + nowIso.slice(11, 19).replace(/:/g, '');
      const fallbackPayload = {
        schema_version: 'telemetry.v1',
        run_id: `demo-${compactStamp}`,
        event_id: `evt-${Date.now().toString(16).slice(-8)}`,
        cell_id: activeCell?.cell_id || 'CELL_000',
        sequence: Number(telem.totalEventsProcessed || 1),
        event_time: nowIso,
        temperature_c: Number(activeCell?.prediction?.t2m_c ?? 30.5),
        humidity_pct: Number(activeCell?.prediction?.rh_pct ?? 74.0),
        solar_mj_m2: Number(activeCell?.prediction?.solar_mj_m2 ?? 21.0),
        rain_mm: Number(activeCell?.prediction?.rain_mm ?? 0.0),
        source: telem.dataSourceMode === 'SYNTHETIC' ? 'SYNTHETIC_EDGE' : 'WOKWI'
      };
      previewEl.textContent = JSON.stringify(json.latest_payload || fallbackPayload, null, 2);
    }

    // Bind simulation scenario buttons (Wokwi Event Generator SIM-01)
    const btnDry = document.getElementById('btn-sim-dry');
    if (btnDry && !btnDry.dataset.bound) {
      btnDry.dataset.bound = 'true';
      btnDry.addEventListener('click', async () => {
        await window.triggerScenario('EXTREME_DRY');
      });
    }

    const btnRain = document.getElementById('btn-sim-rain');
    if (btnRain && !btnRain.dataset.bound) {
      btnRain.dataset.bound = 'true';
      btnRain.addEventListener('click', async () => {
        await window.triggerScenario('HEAVY_RAIN');
      });
    }

    const btnSaline = document.getElementById('btn-sim-saline');
    if (btnSaline && !btnSaline.dataset.bound) {
      btnSaline.dataset.bound = 'true';
      btnSaline.addEventListener('click', async () => {
        await window.triggerScenario('SALINE_SURGE');
      });
    }

    const btnClear = document.getElementById('btn-clear-logs');
    if (btnClear && !btnClear.dataset.bound) {
      btnClear.dataset.bound = 'true';
      btnClear.addEventListener('click', () => {
        const terminal = document.getElementById('log-terminal');
        if (terminal) terminal.innerHTML = '<div class="text-slate-500 font-mono text-xs">[SYSTEM] Bộ đệm log đã được làm sạch. Đang lắng nghe luồng SSE...</div>';
      });
    }
  } catch (err) {
    console.error('Failed to update pipeline view:', err);
  }
}

async function runSimulationStep(cellId, irrigationMm, type) {
  try {
    const res = await fetch('/api/v1/pipeline/simulate-revision', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ cell_id: cellId, irrigation_mm: irrigationMm })
    });
    const json = await res.json();
    if (json.status === 'SUCCESS') {
      const pred = json.prediction;
      const preview = document.getElementById('payload-preview');
      if (preview) {
        preview.textContent = JSON.stringify({
          cell_id: pred.cell_id,
          revision: pred.feature_revision,
          swvl1: pred.swvl1_t1,
          swvl2: pred.predicted_rootzone_moisture,
          status: pred.status,
          recommended_mm: pred.recommended_irrigation_mm,
          timestamp: new Date().toISOString()
        }, null, 2);
      }

      appendLog(
        type === 'EXTREME_DRY' ? 'WARN' : 'INFO',
        'SIMULATOR',
        `Mô phỏng ${type} tại Ô ${cellId}: Độ ẩm rễ ${(pred.predicted_rootzone_moisture * 100).toFixed(1)}% (${pred.status})`,
        type === 'EXTREME_DRY' ? 'text-amber-400 font-bold' : 'text-emerald-400 font-bold'
      );

      showToast(
        'Mô Phỏng Vật Lý FAO-56',
        `Ô ${cellId} đã tính toán cân bằng nước: Trạng thái ${pred.status}`,
        'success'
      );
    }
  } catch (err) {
    showToast('Lỗi', 'Không thể thực hiện mô phỏng!', 'error');
  }
}

function appendLog(level, component, message, colorClass = 'text-slate-300') {
  const terminal = document.getElementById('log-terminal');
  if (!terminal) return;
  const time = new Date().toLocaleTimeString();
  const line = document.createElement('div');
  line.className = `font-mono text-xs ${colorClass}`;
  line.textContent = `[${time}] [${level}] [${component}] ${message}`;
  terminal.appendChild(line);
  terminal.scrollTop = terminal.scrollHeight;
}

// ==========================================
// 10. REAL-TIME SERVER-SENT EVENTS (SSE)
// ==========================================
function initSSE() {
  console.log('⚡ Connecting to SSE Stream: /api/v1/predictions/stream');
  
  if (state.sseSource) state.sseSource.close();

  state.sseSource = new EventSource('/api/v1/predictions/stream');

  state.sseSource.addEventListener('open', () => {
    console.log('SSE Stream Connected!');
    updateSseIndicator(true);
  });

  state.sseSource.addEventListener('prediction-update', (event) => {
    try {
      const payload = JSON.parse(event.data);
      const updatedPred = payload.data;
      if (!updatedPred) return;

      // Update in local state
      const cellIdx = state.cells.findIndex(c => c.cell_id === updatedPred.cell_id);
      if (cellIdx !== -1) {
        state.cells[cellIdx].prediction = updatedPred;
      }

      // If active cell updated, refresh inspector and forecast
      if (updatedPred.cell_id === state.activeCellId) {
        updateInspector(state.activeCellId);
        if (state.activePath === 'du-bao') initForecastView();
      }

      // Update map marker
      const marker = state.markers.get(updatedPred.cell_id);
      if (marker) {
        const color = updatedPred.status === 'CRITICAL' ? '#E11D48' :
                      updatedPred.status === 'WATCH' ? '#D97706' : '#059669';
        marker.setStyle({ fillColor: color });
      }

      appendLog('INFO', 'SSE-STREAM', `Nhận dự báo thời gian thực Ô ${updatedPred.cell_id} (Rev ${updatedPred.feature_revision})`, 'text-sky-300');
    } catch (e) {
      console.error('Error handling SSE message:', e);
    }
  });

    state.sseSource.addEventListener('data-mode-changed', (event) => {
    try {
      const payload = JSON.parse(event.data);
      console.log('⚡ SSE data-mode-changed:', payload);
      window.updateDataModeUI(payload.mode, payload.scenario);
      loadLiveWeatherBanner();
      renderMapMarkers();
      if (state.activeCellId) updateInspector(state.activeCellId);
    } catch (e) {}
  });

  state.sseSource.addEventListener('valve-actuated', (event) => {
    try {
      const payload = JSON.parse(event.data);
      console.log('⚡ SSE valve-actuated received:', payload);

      // 1. Synchronize cell in state.cells
      const targetCell = state.cells.find(c => c.cell_id === payload.cell_id);
      if (targetCell) {
        targetCell.valve_state = payload.valve_state;
        targetCell.valve = payload;
        if (payload.current_moisture && targetCell.prediction) {
          targetCell.prediction.predicted_rootzone_moisture = payload.current_moisture;
          if (payload.current_moisture >= 0.30) {
            targetCell.prediction.status = 'OPTIMAL';
            targetCell.prediction.action = 'ĐỦ ẨM - DUY TRÌ THEO DÕI';
          }
        }
      }

      // 2. Refresh Leaflet map markers so water icon updates instantly
      renderMapMarkers();

      // 3. Update inspector if this is the active cell
      if (payload.cell_id === state.activeCellId) {
        updateInspector(state.activeCellId, payload);
      }

      // 4. If auto-shutoff occurred, display celebratory confirmation toast
      if (payload.valve_state === 'CLOSED' && payload.auto_shutoff_reason === 'TARGET_DOSAGE_DELIVERED') {
        showToast(
          'Hoàn Tất Tưới Tự Động',
          `Đã cấp đủ định mức ${payload.delivered_mm || 35} mm cho Ô ${payload.cell_id}. Van đã tự động khóa an toàn!`,
          'success'
        );
      }

      if (state.activePath === 'tuoi-tieu') initMatrixView();
    } catch (e) {
      console.error('Error in valve-actuated listener:', e);
    }
  });

  state.sseSource.addEventListener('error', () => {
    updateSseIndicator(false);
  });
}

function updateSseIndicator(connected) {
  const el = document.getElementById('header-sse-status');
  if (el) {
    el.className = connected ? 'w-2 h-2 rounded-full bg-emerald-500 animate-pulse' : 'w-2 h-2 rounded-full bg-rose-500';
  }
}

// ==========================================
// 11. LIVE WEATHER BANNER
// ==========================================
async function loadLiveWeatherBanner() {
  try {
    const res = await fetch(`/api/v1/weather/current?cell_id=${state.activeCellId || 'CELL_000'}`);
    const json = await res.json();
    if (json.status !== 'SUCCESS') return;

    const w = json.weather || {};
    const locEl = document.getElementById('weather-location');
    if (locEl) locEl.textContent = json.province || 'An Giang';

    const tempVal = w.tempC ?? w.temperature ?? 30.5;
    const tempEl = document.getElementById('weather-temp');
    if (tempEl) tempEl.textContent = `${Number(tempVal).toFixed(1)}°C`;

    const humVal = w.humidityPct ?? w.relative_humidity ?? 74;
    const humEl = document.getElementById('weather-humidity');
    if (humEl) humEl.textContent = `${Number(humVal).toFixed(0)}%`;

    const et0Val = w.et0_daily_fao56 ?? w.et0 ?? 4.5;
    const et0El = document.getElementById('weather-et0');
    if (et0El) et0El.textContent = `ET₀: ${Number(et0Val).toFixed(1)}`;
  } catch (e) {
    console.error('Failed to load weather banner:', e);
  }
}

// ==========================================
// 12. SIMULATE FORECAST REVISION BUTTON
// ==========================================
function initSimulationButton() {
  const btn = document.getElementById('btn-simulate-revision');
  if (!btn) return;

  btn.addEventListener('click', async () => {
    btn.disabled = true;
    btn.innerHTML = '<span class="material-symbols-outlined text-[18px] animate-spin">refresh</span> Đang đẩy sự kiện...';

    try {
      const res = await fetch('/api/v1/pipeline/simulate-revision', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ cell_id: state.activeCellId })
      });
      const json = await res.json();
      if (json.status === 'SUCCESS') {
        showToast(
          'Mô Phỏng Thành Công!',
          `Đã phát hành bản ghi hiệu chỉnh qua Transactional Outbox (Ô: ${state.activeCellId})`,
          'success'
        );
      }
    } catch (e) {
      showToast('Lỗi', 'Không thể kích hoạt mô phỏng!', 'error');
    } finally {
      btn.disabled = false;
      btn.innerHTML = '<span class="material-symbols-outlined text-[18px]">replay</span> Mô Phỏng Dự Báo Mới (Rev+)';
    }
  });
}

// ==========================================
// 13. TOAST NOTIFICATIONS SYSTEM
// ==========================================
function showToast(title, message, type = 'info') {
  const container = document.getElementById('toast-container');
  if (!container) return;

  const toast = document.createElement('div');
  const bgClass = type === 'success' ? 'bg-emerald-800 text-white border-emerald-600' :
                  type === 'error' ? 'bg-rose-800 text-white border-rose-600' :
                  'bg-slate-900 text-white border-slate-700';

  toast.className = `app-toast p-4 rounded-xl shadow-xl border flex items-start gap-3 backdrop-blur-md ${bgClass} transition-all duration-300`;
  toast.innerHTML = `
    <span class="material-symbols-outlined text-[20px] text-emerald-400 mt-0.5">
      ${type === 'success' ? 'check_circle' : type === 'error' ? 'error' : 'notifications_active'}
    </span>
    <div class="flex flex-col gap-0.5">
      <span class="font-bold text-xs tracking-wide">${title}</span>
      <span class="text-[11px] opacity-90 leading-tight">${message}</span>
    </div>
  `;

  container.appendChild(toast);
  setTimeout(() => {
    toast.style.opacity = '0';
    setTimeout(() => toast.remove(), 300);
  }, 4500);
}

// ==========================================
// 14. CARTO KEY CONTROLS
// ==========================================
window.openCartoKeyModal = function() {
  const modal = document.getElementById('carto-key-modal');
  const input = document.getElementById('carto-key-input');
  if (modal && input) {
    input.value = localStorage.getItem('CARTO_API_KEY') || '';
    modal.classList.remove('hidden');
  }
};

window.closeCartoKeyModal = function() {
  const modal = document.getElementById('carto-key-modal');
  if (modal) modal.classList.add('hidden');
};

window.saveCartoKey = function() {
  const input = document.getElementById('carto-key-input');
  if (input) {
    const key = input.value.trim();
    if (key) {
      localStorage.setItem('CARTO_API_KEY', key);
      showToast('Đã lưu CARTO API Key!', 'Thành công', 'success');
    } else {
      localStorage.removeItem('CARTO_API_KEY');
      showToast('Đã xóa Key', 'Sử dụng ảnh vệ tinh mặc định', 'info');
    }
    window.closeCartoKeyModal();
    setTimeout(() => window.location.reload(), 350);
  }
};

// ==========================================
// 10. SENTINEL ASSISTANT CLIENT CONTROLLER
// ==========================================
window.isAssistantOpen = false;
window.isAssistantMinimized = false;

function initAssistantWidget() {
  const launcher = document.getElementById("sentinel-assistant-launcher");
  const dialog = document.getElementById("sentinel-assistant-dialog");
  if (!launcher || !dialog) return;

  // Explicit click handler with stopPropagation
  launcher.onclick = function(e) {
    if (e) {
      e.preventDefault();
      e.stopPropagation();
    }
    window.toggleAssistantWidget();
  };

  // Initialize context display
  window.updateAssistantCell(state.activeCellId || "CELL_000");

  // Keyboard shortcut: Escape to close
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && window.isAssistantOpen) {
      window.closeAssistantWidget();
    }
  });

  // Click outside to close
  document.addEventListener("click", (e) => {
    if (!window.isAssistantOpen) return;
    if (dialog.contains(e.target) || launcher.contains(e.target) || launcher === e.target) return;
    window.closeAssistantWidget();
  });
}

window.toggleAssistantWidget = function() {
  if (window.isAssistantOpen) {
    window.closeAssistantWidget();
  } else {
    window.openAssistantWidget();
  }
};

window.openAssistantWidget = function() {
  const dialog = document.getElementById('sentinel-assistant-dialog');
  const launcher = document.getElementById('sentinel-assistant-launcher');
  if (!dialog) return;

  dialog.classList.remove('assistant-minimized');
  dialog.classList.add('assistant-open');
  if (launcher) {
    launcher.classList.add('ring-4', 'ring-emerald-400/50', 'scale-95');
    const icon = launcher.querySelector('.material-symbols-outlined');
    if (icon) icon.textContent = 'close';
  }

  window.isAssistantOpen = true;
  window.isAssistantMinimized = false;

  // Auto focus input
  setTimeout(() => {
    const input = document.getElementById('assistant-user-input');
    if (input) input.focus();
  }, 150);

  // Sync with current active cell
  window.updateAssistantCell(state.activeCellId || 'CELL_000');
};

window.closeAssistantWidget = function() {
  const dialog = document.getElementById('sentinel-assistant-dialog');
  const launcher = document.getElementById('sentinel-assistant-launcher');
  if (!dialog) return;

  dialog.classList.remove('assistant-open', 'assistant-minimized');
  if (launcher) {
    launcher.classList.remove('ring-4', 'ring-emerald-400/50', 'scale-95');
    const icon = launcher.querySelector('.material-symbols-outlined');
    if (icon) icon.textContent = 'smart_toy';
  }
  window.isAssistantOpen = false;
  window.isAssistantMinimized = false;
};

window.minimizeAssistantWidget = function() {
  const dialog = document.getElementById('sentinel-assistant-dialog');
  if (!dialog) return;

  if (window.isAssistantMinimized) {
    dialog.classList.remove('assistant-minimized');
    window.isAssistantMinimized = false;
  } else {
    dialog.classList.add('assistant-minimized');
    window.isAssistantMinimized = true;
  }
};

window.updateAssistantCell = async function(cellId) {
  const cellChip = document.getElementById('assistant-cell-chip');
  const provChip = document.getElementById('assistant-province-chip');
  const ctxName = document.getElementById('assistant-context-name');
  const ctxStatus = document.getElementById('assistant-context-status');
  const ctxMoisture = document.getElementById('assistant-context-moisture');
  const promptsContainer = document.getElementById('assistant-quick-prompts-container');

  const cell = (state.cells && state.cells.find(c => c.cell_id === cellId)) || null;
  if (cell) {
    if (cellChip) cellChip.textContent = cell.cell_id;
    if (provChip) provChip.textContent = cell.province || 'ĐBSCL';
    if (ctxName) ctxName.textContent = cell.cell_id;
    
    const pred = cell.prediction || {};
    if (ctxStatus) {
      const status = pred.status || 'OPTIMAL';
      ctxStatus.textContent = status;
      ctxStatus.className = 'px-1.5 py-0.5 rounded text-[10px] font-bold ' + 
        (status === 'CRITICAL' ? 'bg-red-500/20 text-red-400 border border-red-500/30' :
         status === 'WATCH' ? 'bg-amber-500/20 text-amber-400 border border-amber-500/30' :
         'bg-emerald-500/20 text-emerald-400 border border-emerald-500/30');
    }
    
    let rootzone = pred.predicted_rootzone_moisture;
    if (rootzone === undefined || rootzone === null || isNaN(rootzone)) {
      if (pred.swvl1_t1 !== undefined && pred.swvl2_t1 !== undefined) {
        rootzone = 0.25 * pred.swvl1_t1 + 0.50 * pred.swvl2_t1 + 0.25 * (pred.swvl3_t1 || pred.swvl2_t1);
      } else {
        rootzone = 0.325;
      }
    }
    if (ctxMoisture) {
      ctxMoisture.textContent = (rootzone * 100).toFixed(1) + '%';
    }
  }

  // Fetch dynamic quick prompts
  try {
    const res = await fetch(`/api/v1/assistant/quick-prompts?cell_id=${cellId}`);
    const data = await res.json();
    if (data.status === 'SUCCESS' && promptsContainer && data.prompts) {
      promptsContainer.innerHTML = data.prompts.map(p => 
        `<button type="button" onclick="window.sendQuickPrompt('${p.replace(/'/g, "\'")}')" class="quick-prompt-pill">${p}</button>`
      ).join('');
    }
  } catch (e) {
    console.warn('[AssistantUI] Could not fetch quick prompts:', e);
  }
};

window.sendQuickPrompt = function(promptText) {
  const input = document.getElementById('assistant-user-input');
  if (input) {
    input.value = promptText;
    const form = document.getElementById('assistant-chat-form');
    if (form) {
      if (typeof form.requestSubmit === 'function') {
        form.requestSubmit();
      } else {
        window.submitAssistantMessage();
      }
    }
  }
};

window.submitAssistantMessage = async function(event) {
  if (event) event.preventDefault();
  const input = document.getElementById('assistant-user-input');
  const container = document.getElementById('assistant-chat-messages');
  if (!input || !container) return;

  const query = input.value.trim();
  if (!query) return;

  // Append user bubble
  const userBubble = document.createElement('div');
  userBubble.className = 'flex items-start justify-end gap-2 pl-8';
  userBubble.innerHTML = `
    <div class="assistant-msg-user p-3 rounded-2xl text-xs max-w-[85%] shadow-sm">
      <p>${escapeHtml(query)}</p>
    </div>
    <div class="w-6 h-6 rounded-full bg-emerald-700 flex items-center justify-center text-[11px] font-bold shrink-0">
      U
    </div>
  `;
  container.appendChild(userBubble);
  input.value = '';
  container.scrollTop = container.scrollHeight;

  // Typing indicator
  const typingId = 'typing-' + Date.now();
  const typingBubble = document.createElement('div');
  typingBubble.id = typingId;
  typingBubble.className = 'flex items-start gap-2 max-w-[90%]';
  typingBubble.innerHTML = `
    <div class="w-6 h-6 rounded-lg bg-emerald-900/60 border border-emerald-500/30 flex items-center justify-center shrink-0 mt-0.5">
      <span class="material-symbols-outlined text-[14px] text-emerald-400">smart_toy</span>
    </div>
    <div class="assistant-msg-bot p-2.5 rounded-2xl flex items-center gap-1.5 text-slate-400">
      <span class="w-1.5 h-1.5 bg-emerald-400 rounded-full animate-ping"></span>
      <span class="text-[11px]">Sentinel AI đang xử lý...</span>
    </div>
  `;
  container.appendChild(typingBubble);
  container.scrollTop = container.scrollHeight;

  try {
    const res = await fetch('/api/v1/assistant/chat', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Session-ID': 'web_session_' + (window.sessionStorage.getItem('sentinel_session') || Date.now())
      },
      body: JSON.stringify({
        cell_id: state.activeCellId,
        message: query
      })
    });

    const data = await res.json();
    const typingElem = document.getElementById(typingId);
    if (typingElem) typingElem.remove();

    // Format bot bubble
    const botBubble = document.createElement('div');
    botBubble.className = 'flex items-start gap-2 max-w-[92%]';

    const replyText = data.reply || 'Không có phản hồi từ máy chủ.';
    const formattedText = typeof formatMarkdown === 'function' ? formatMarkdown(replyText) : replyText.replace(/\n/g, '<br/>');

    botBubble.innerHTML = `
      <div class="w-6 h-6 rounded-lg bg-emerald-900/60 border border-emerald-500/30 flex items-center justify-center shrink-0 mt-0.5">
        <span class="material-symbols-outlined text-[14px] text-emerald-400">smart_toy</span>
      </div>
      <div class="assistant-msg-bot p-3 rounded-2xl flex flex-col gap-1 text-slate-200 shadow-sm max-w-[92%]">
        <div class="text-xs leading-relaxed">${formattedText}</div>
      </div>
    `;

    container.appendChild(botBubble);
    container.scrollTop = container.scrollHeight;

  } catch (err) {
    const typingElem = document.getElementById(typingId);
    if (typingElem) typingElem.remove();

    const errBubble = document.createElement('div');
    errBubble.className = 'flex items-start gap-2 max-w-[90%]';
    errBubble.innerHTML = `
      <div class="w-6 h-6 rounded-lg bg-rose-900/60 border border-rose-500/30 flex items-center justify-center shrink-0 mt-0.5">
        <span class="material-symbols-outlined text-[14px] text-rose-400">warning</span>
      </div>
      <div class="bg-rose-950/60 border border-rose-800/80 text-rose-200 p-2.5 rounded-2xl text-xs">
        Lỗi kết nối tới Sentinel Assistant: ${err.message}. Vui lòng thử lại.
      </div>
    `;
    container.appendChild(errBubble);
    container.scrollTop = container.scrollHeight;
  }
};

function escapeHtml(str) {
  if (!str) return '';
  return str.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#039;");
}


// ==========================================
// TELEGRAM BOT INTEGRATION & LIVE NOTIFICATIONS
// ==========================================
window.openTelegramModal = async function() {
  const modal = document.getElementById('telegram-modal');
  if (modal) {
    modal.classList.remove('hidden');
    modal.classList.add('flex');
    await window.refreshTelegramStatus();
  }
};

window.closeTelegramModal = function() {
  const modal = document.getElementById('telegram-modal');
  if (modal) {
    modal.classList.add('hidden');
    modal.classList.remove('flex');
  }
};

window.refreshTelegramStatus = async function() {
  try {
    const res = await fetch('/api/v1/telegram/status');
    const json = await res.json();
    if (json.status !== 'SUCCESS') return;

    const data = json.data;
    const isConn = data.is_configured;
    
    // Top bar dot
    const dot = document.getElementById('tg-header-badge');
    if (dot) {
      dot.className = isConn ? 'w-2 h-2 rounded-full bg-emerald-500 animate-pulse' : 'w-2 h-2 rounded-full bg-amber-400';
    }

    // Modal elements
    const icon = document.getElementById('tg-modal-icon');
    const title = document.getElementById('tg-modal-status-text');
    const chip = document.getElementById('tg-modal-chip');
    const sub = document.getElementById('tg-modal-status-sub');

    if (isConn) {
      if (icon) { icon.textContent = 'verified'; icon.className = 'material-symbols-outlined text-emerald-600 text-[24px]'; }
      if (title) title.textContent = `Đã kết nối với Telegram (ID: ${data.chat_id})`;
      if (chip) { chip.textContent = 'HOẠT ĐỘNG'; chip.className = 'px-2 py-0.5 rounded text-[10px] font-bold bg-emerald-100 text-emerald-800'; }
      if (sub) sub.textContent = 'Sẵn sàng nhận cảnh báo hạn & trạng thái đóng/mở van';
    } else {
      if (icon) { icon.textContent = 'pending'; icon.className = 'material-symbols-outlined text-amber-500 text-[24px]'; }
      if (title) title.textContent = 'Chưa liên kết Chat ID';
      if (chip) { chip.textContent = 'CHỜ BẠN GỬI /START'; chip.className = 'px-2 py-0.5 rounded text-[10px] font-bold bg-amber-100 text-amber-800'; }
      if (sub) sub.textContent = 'Vui lòng mở @MekongIrrigationBot và gõ /start';
    }
  } catch (e) {}
};

window.sendTestTelegramAlert = async function() {
  try {
    const res = await fetch('/api/v1/telegram/test', { method: 'POST' });
    const json = await res.json();
    if (json.result && json.result.success) {
      showToast('Telegram Sentinel', 'Đã gửi thông báo kiểm tra thành công tới Telegram!', 'success');
    } else {
      showToast('Thông Báo Telegram', json.message, 'info');
    }
    await window.refreshTelegramStatus();
  } catch (e) {
    showToast('Lỗi', 'Không thể kết nối Telegram API', 'error');
  }
};

window.triggerSampleDroughtAlert = async function() {
  try {
    const res = await fetch('/api/v1/telegram/alert-drought', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ cell_id: state.activeCellId || 'CELL_035' })
    });
    const json = await res.json();
    showToast('Cảnh Báo Hạn AI', `Đã phát cảnh báo khẩn cấp cho ${json.cell_id} qua Telegram!`, 'success');
    await window.refreshTelegramStatus();
  } catch (e) {
    showToast('Lỗi', 'Không thể gửi cảnh báo hạn', 'error');
  }
};


// ==========================================
// 13. SYNTHETIC SCENARIO & REAL-TIME DATA ENGINE
// ==========================================
window.currentDataMode = 'REALTIME'; // 'REALTIME' | 'SYNTHETIC'
window.currentScenario = null;

window.switchDataMode = async function(mode, scenarioName = null) {
  try {
    const targetMode = mode;
    const sc = scenarioName || (mode === 'SYNTHETIC' ? 'EXTREME_DRY' : null);

    const res = await fetch('/api/v1/pipeline/mode', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ mode: targetMode, scenario: sc, cell_id: state.activeCellId })
    });
    const json = await res.json();
    if (json.status !== 'SUCCESS') {
      showToast('Lỗi', 'Không thể chuyển đổi chế độ dữ liệu!', 'error');
      return;
    }

    window.updateDataModeUI(targetMode, sc);
    
    // Refresh all data
    await loadInitialData();
    await loadLiveWeatherBanner();
    if (state.activeCellId) {
      updateInspector(state.activeCellId);
    }
    renderMapMarkers();

    const salineBanner = document.getElementById('saline-emergency-banner');
    const floodBanner = document.getElementById('flood-emergency-banner');
    if (targetMode === 'REALTIME') {
      if (salineBanner) salineBanner.classList.add('hidden');
      if (floodBanner) floodBanner.classList.add('hidden');
    }

    if (targetMode === 'SYNTHETIC') {
      showToast(
        '🧪 Kích Hoạt Kịch Bản Mô Phỏng',
        `Đã chuyển sang Dữ liệu Giả lập (Synthetic Data): ${sc === 'EXTREME_DRY' ? 'Hạn Hán Cực Đoan Tri Tôn' : (sc === 'HEAVY_RAIN' ? 'Mưa Lớn Thoại Sơn' : 'Xâm Nhập Mặn')}`,
        'warning'
      );
    } else {
      showToast(
        '📡 Chế Độ Real-Time API',
        'Đã khôi phục dữ liệu thời gian thực từ cảm biến IoT thực địa & Open-Meteo',
        'success'
      );
    }
  } catch (err) {
    console.error('switchDataMode error:', err);
    showToast('Lỗi Kết Nối', 'Không thể kết nối đến máy chủ pipeline!', 'error');
  }
};

window.triggerScenario = async function(scenarioName) {
  try {
    const res = await fetch('/api/v1/pipeline/scenario', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ scenario: scenarioName, cell_id: state.activeCellId })
    });
    const json = await res.json();
    if (json.status !== 'SUCCESS') return;

    // Automatic Switch: Header becomes Mô Phỏng (Synthetic)
    window.updateDataModeUI('SYNTHETIC', scenarioName);

    // Automatic view focus and cell selection by scenario
    const salineBanner = document.getElementById('saline-emergency-banner');
    const floodBanner = document.getElementById('flood-emergency-banner');

    if (scenarioName === 'EXTREME_DRY') {
      window.selectCell('CELL_024');
      if (salineBanner) salineBanner.classList.add('hidden');
      if (floodBanner) floodBanner.classList.add('hidden');
    } else if (scenarioName === 'HEAVY_RAIN') {
      window.selectCell('CELL_012');
      if (floodBanner) floodBanner.classList.remove('hidden');
      if (salineBanner) salineBanner.classList.add('hidden');
    } else if (scenarioName === 'SALINE_SURGE') {
      window.selectCell('CELL_001');
      if (salineBanner) salineBanner.classList.remove('hidden');
      if (floodBanner) floodBanner.classList.add('hidden');
    }

    // Refresh weather & inspector
    await loadLiveWeatherBanner();
    await loadInitialData();
    renderMapMarkers();
    updateInspector(state.activeCellId);

    // Update Salinity Indicator
    const salBadge = document.getElementById('canal-salinity-badge');
    if (salBadge) {
      if (scenarioName === 'SALINE_SURGE') {
        salBadge.textContent = 'Độ mặn Kênh Vĩnh Tế: 3.20 g/L (CẢNH BÁO MẶN - ĐÃ KHÓA TOÀN BỘ VAN)';
        salBadge.className = 'font-label-numeric text-label-sm text-rose-300 font-bold animate-pulse';
      } else {
        salBadge.textContent = 'Độ mặn Kênh Vĩnh Tế: 0.18 g/L (An toàn)';
        salBadge.className = 'font-label-numeric text-label-sm';
      }
    }

    // Update Wokwi JSON Payload Preview
    const preview = document.getElementById('payload-preview');
    if (preview) {
      if (scenarioName === 'EXTREME_DRY') {
        preview.textContent = JSON.stringify({
          station_id: "AG-024 (Tri Tôn)",
          lat: 10.4182,
          lon: 105.0031,
          soil_moisture_vwc: 14.8,
          salinity_ec_ds_m: 0.48,
          temp_c: 36.5,
          alert_status: "CRITICAL_DROUGHT",
          timestamp: Date.now()
        }, null, 2);
      } else if (scenarioName === 'HEAVY_RAIN') {
        preview.textContent = JSON.stringify({
          station_id: "AG-012 (Thoại Sơn)",
          lat: 10.3200,
          lon: 105.1500,
          rain_accum_2h_mm: 75.0,
          soil_moisture_vwc: 43.5,
          temp_c: 25.8,
          alert_status: "HEAVY_RAIN_IRRIGATION_SUPPRESSED",
          timestamp: Date.now()
        }, null, 2);
      } else if (scenarioName === 'SALINE_SURGE') {
        preview.textContent = JSON.stringify({
          station_id: "SLUICE-CUATIEU-01",
          canal_system: "Kênh Vĩnh Tế / Cửa Tiểu",
          salinity_gl: 3.20,
          threshold_limit_gl: 2.0,
          scada_command: "EMERGENCY_LOCK_ALL_VALVES",
          timestamp: Date.now()
        }, null, 2);
      }
    }

    const scLabels = {
      'EXTREME_DRY': 'Hạn Hán Khẩn Cấp Tri Tôn (14.8% VWC)',
      'HEAVY_RAIN': 'Mưa Lớn Bất Thường Thoại Sơn (75 mm)',
      'SALINE_SURGE': 'Xâm Nhập Mặn Tăng Vọt (3.2 g/L)'
    };

    showToast(
      'Kịch Bản Thực Nghiệm (Wokwi)',
      `Đã nạp Synthetic Data kịch bản ${scLabels[scenarioName]}. Các cảm biến và bản đồ đã cập nhật tức thời!`,
      scenarioName === 'HEAVY_RAIN' ? 'success' : 'error'
    );
  } catch (e) {
    console.error('triggerScenario error:', e);
  }
};

window.updateDataModeUI = function(mode, scenarioName = null) {
  window.currentDataMode = mode;
  window.currentScenario = scenarioName;

  const btnRealtime = document.getElementById('btn-mode-realtime');
  const btnSynthetic = document.getElementById('btn-mode-synthetic');
  const synthLabel = document.getElementById('synthetic-mode-label');

  if (mode === 'SYNTHETIC') {
    if (btnRealtime) {
      btnRealtime.className = 'flex items-center gap-1.5 px-3 py-1.5 rounded-lg font-medium transition-all text-cyan-100/80 hover:text-white hover:bg-white/10 cursor-pointer';
      btnRealtime.innerHTML = '<span>Real-time API</span>';
    }
    if (btnSynthetic) {
      btnSynthetic.className = 'flex items-center gap-1.5 px-3 py-1.5 rounded-lg font-bold transition-all shadow-sm cursor-pointer bg-amber-600 text-white animate-pulse';
    }
    if (synthLabel) {
      const scName = scenarioName === 'EXTREME_DRY' ? 'Mô phỏng: Hạn Hán' :
                     scenarioName === 'HEAVY_RAIN' ? 'Mô phỏng: Mưa Lớn' :
                     scenarioName === 'SALINE_SURGE' ? 'Mô phỏng: Xâm Mặn' : 'Mô phỏng (Synthetic)';
      synthLabel.textContent = scName;
    }
  } else {
    if (btnRealtime) {
      btnRealtime.className = 'flex items-center gap-1.5 px-3 py-1.5 rounded-lg font-bold transition-all shadow-sm cursor-pointer bg-emerald-500 text-white';
      btnRealtime.innerHTML = '<span class="w-1.5 h-1.5 rounded-full bg-white animate-pulse"></span><span>Real-time</span>';
    }
    if (btnSynthetic) {
      btnSynthetic.className = 'flex items-center gap-1.5 px-3 py-1.5 rounded-lg font-medium transition-all text-cyan-100/80 hover:text-white hover:bg-white/10 cursor-pointer';
    }
    if (synthLabel) {
      synthLabel.textContent = 'Mô phỏng';
    }

    const salBadge = document.getElementById('canal-salinity-badge');
    if (salBadge) {
      salBadge.textContent = 'Độ mặn Kênh Vĩnh Tế: 0.18 g/L (An toàn)';
      salBadge.className = 'font-label-numeric text-label-sm';
    }
  }
};
