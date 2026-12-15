---
name: Mekong Delta Precision Hydro
colors:
  surface: '#f8f9ff'
  surface-dim: '#cbdbf5'
  surface-bright: '#f8f9ff'
  surface-container-lowest: '#ffffff'
  surface-container-low: '#eff4ff'
  surface-container: '#e5eeff'
  surface-container-high: '#dce9ff'
  surface-container-highest: '#d3e4fe'
  on-surface: '#0b1c30'
  on-surface-variant: '#414844'
  inverse-surface: '#213145'
  inverse-on-surface: '#eaf1ff'
  outline: '#717973'
  outline-variant: '#c1c8c2'
  surface-tint: '#3f6653'
  primary: '#012d1d'
  on-primary: '#ffffff'
  primary-container: '#1b4332'
  on-primary-container: '#86af99'
  inverse-primary: '#a5d0b9'
  secondary: '#006398'
  on-secondary: '#ffffff'
  secondary-container: '#5bb8fe'
  on-secondary-container: '#00476e'
  tertiary: '#002d1c'
  on-tertiary: '#ffffff'
  tertiary-container: '#00452e'
  on-tertiary-container: '#75b393'
  error: '#ba1a1a'
  on-error: '#ffffff'
  error-container: '#ffdad6'
  on-error-container: '#93000a'
  primary-fixed: '#c1ecd4'
  primary-fixed-dim: '#a5d0b9'
  on-primary-fixed: '#002114'
  on-primary-fixed-variant: '#274e3d'
  secondary-fixed: '#cce5ff'
  secondary-fixed-dim: '#93ccff'
  on-secondary-fixed: '#001d31'
  on-secondary-fixed-variant: '#004b73'
  tertiary-fixed: '#b1f0ce'
  tertiary-fixed-dim: '#95d4b3'
  on-tertiary-fixed: '#002114'
  on-tertiary-fixed-variant: '#0e5138'
  background: '#f8f9ff'
  on-background: '#0b1c30'
  surface-variant: '#d3e4fe'
typography:
  headline-lg:
    fontFamily: Plus Jakarta Sans
    fontSize: 32px
    fontWeight: '700'
    lineHeight: 40px
  headline-lg-mobile:
    fontFamily: Plus Jakarta Sans
    fontSize: 24px
    fontWeight: '700'
    lineHeight: 32px
  headline-md:
    fontFamily: Plus Jakarta Sans
    fontSize: 24px
    fontWeight: '600'
    lineHeight: 32px
  headline-sm:
    fontFamily: Plus Jakarta Sans
    fontSize: 18px
    fontWeight: '600'
    lineHeight: 26px
  body-lg:
    fontFamily: Plus Jakarta Sans
    fontSize: 16px
    fontWeight: '400'
    lineHeight: 24px
  body-md:
    fontFamily: Plus Jakarta Sans
    fontSize: 14px
    fontWeight: '400'
    lineHeight: 20px
  body-sm:
    fontFamily: Plus Jakarta Sans
    fontSize: 12px
    fontWeight: '400'
    lineHeight: 18px
  label-numeric:
    fontFamily: JetBrains Mono
    fontSize: 14px
    fontWeight: '500'
    lineHeight: 20px
  label-sm:
    fontFamily: Plus Jakarta Sans
    fontSize: 11px
    fontWeight: '600'
    lineHeight: 16px
rounded:
  sm: 0.25rem
  DEFAULT: 0.5rem
  md: 0.75rem
  lg: 1rem
  xl: 1.5rem
  full: 9999px
spacing:
  gutter: 1rem
  gutter-desktop: 1.5rem
  margin: 1rem
  margin-desktop: 1.5rem
  space-xs: 0.25rem
  space-sm: 0.5rem
  space-md: 0.75rem
  space-lg: 1.25rem
  space-xl: 2rem
---

## Brand & Style

This design system drives an agronomic decision-support platform engineered for precision agriculture in the Mekong Delta. The operational environment demands an interface that bridges high-density hydrological science with clear, rapid field action. 

The aesthetic is grounded in **Precision Modernism**: a high-legibility, map-first paradigm combining scientific rigor with functional clarity. The platform treats every interface element as an analytical tool rather than decorative chrome. Visual clutter is stripped away to favor high-contrast geospatial boundaries, explicit moisture telemetry, and authoritative agronomical advisories. 

Target users range from agricultural enterprise operators, cooperative managers, and agronomists to regional water resource authorities. The interface instills calm operational control, algorithmic confidence, and immediate situational awareness. By framing hydrological data inside a strictly stratified hierarchy ("Current Sensor Telemetry" → "T+1 to T+3 Predictive Outlook" → "Deterministic Irrigation Action"), the interface removes ambiguity during critical drought or saline intrusion cycles.

## Colors

The color palette reflects the ecology of the Mekong Basin—deep mangrove greens, riparian waters, and fertile alluvial soil—engineered strictly for data legibility, scientific monitoring, and actionable alerting.

### Core Swatches
- **Primary (`#1B4332`)**: Deep Forest Green serves as the primary brand anchor, executive headings, high-priority system states, and stable framing surfaces.
- **Secondary (`#0284C7`)**: Mekong Hydro Blue governs moisture metrics, precipitation vectors, sensor probes, and hydraulic valve activations.
- **Tertiary (`#2D6A4F`)**: Mid-canopy vegetative green, deployed for secondary callouts, positive trends, and non-critical agricultural confirmations.
- **Neutral (`#64748B`)**: Slate neutral handling secondary labeling, metadata, grid borders, and non-actionable axis lines.

### Foundation & Surfaces
- **Canvas / Background**: `#F7F9F7` (soft biological off-white reducing field glare under direct sun).
- **Surface / Card**: `#FFFFFF` with fine hair-width structural borders (`#E2E8F0`).
- **Telemetry Bar Neutral Surface**: `#0F172A` (deep slate used exclusively for map-floating sensor telemetry bands).

### Semantic Decision Statuses (Tri-Tier State Logic)
- **Normal (Optimal Hydration / No Irrigation Needed)**:
  - Text & Icon: Emerald Green (`#16A34A`)
  - Surface Tint: `#DCFCE7`
  - Border: `#86EFAC`
- **Watch (Marginal Moisture / Salt Intrusion Risk / Monitoring)**:
  - Text & Icon: Amber (`#D97706`)
  - Surface Tint: `#FEF3C7`
  - Border: `#FDE68A`
- **Critical / Irrigation Action Needed (Moisture Deficit / High Stress)**:
  - Text & Icon: Crimson Red (`#DC2626`)
  - Surface Tint: `#FEE2E2`
  - Border: `#FCA5A5`

## Typography

The type system prioritizes structural hierarchy, ergonomic readability in high-ambient-light settings, and numerical precision.

- **Primary Interface Font (`Plus Jakarta Sans`)**: Delivers crisp geometric geometry with wide apertures and clean terminals, making technical Vietnamese diacritics effortlessly legible at both high-density dashboard scales and compact handheld devices.
- **Monospaced Telemetry Font (`JetBrains Mono`)**: Mandated for all hydraulic readings, GPS lat/long markers, volumetric discharge rates ($m^3/h$), tensiometer figures (kPa), and volumetric water content percentages (% VWC). Tabular lining numbers prevent layout jitter across real-time sensor streams.

All headline sizes above 24px convert to proportional mobile scales to safeguard analytical viewport real estate.

## Layout & Spacing

This design system uses a **Map-Centric Hybrid Fluid Grid**. The map canvas serves as the spatial root (`z-index: 0`), anchored beneath responsive analytics sheets and analytical split panes.

### Breakpoint Strategy
- **Desktop (≥ 1280px)**: 
  - Central or full-bleed interactive GIS map layer.
  - Persistent left-docked Agronomic Sector Rail (320px).
  - Floating dynamic Right Inspector Drawer (380px or 440px) displaying the **3-Tier Decision Matrix**.
  - Top floating Telemetry Navigation Strip.
- **Tablet (768px - 1279px)**:
  - Collapsible side drawers converting into bottom-docked sliding bottom sheets.
  - Telemetry strip condenses to critical sector badges.
- **Mobile (< 768px)**:
  - Full-screen base map with a two-position draggable bottom sheet (Peek: Status & Recommendation; Expanded: Full 3-Tier analytics and sensor logs).
  - System telemetry collapses into a horizontal-scrolling sticky top bar.

### The 3-Tier Vertical Flow (Card Architecture)
Every operational detail pane must strictly observe this stack order:
1. **Tier 1 (Current Reality)**: Real-time sensor metrics (Root zone VWC, Soil Temp, Salinity/EC).
2. **Tier 2 (Predictive Trajectory T+1 to T+3)**: Projected evapotranspiration (ET0), rain probability, soil water depletion curve.
3. **Tier 3 (Prescriptive Decision)**: Explicit advisory banner ("CẦN TƯỚI NGAY", "NGƯNG TƯỚI - NGUY CƠ NHIỄM MẶN", "ĐỦ ẨM").

## Elevation & Depth

To preserve scientific precision, elevation rejects skeuomorphic shadows and dramatic blurs. Visual depth relies on **crisp structural borders (`#E2E8F0`)** coupled with targeted ambient environmental diffusion.

- **Layer 0 (Canvas/Geospatial Layer)**: The operational map layer (satellite, vegetative NDVI index, or hydrology overlay) positioned flush at the foundation.
- **Layer 1 (Card & Module Deck)**: Background `#FFFFFF`, 1px solid `#E2E8F0` border, `box-shadow: 0 1px 3px 0 rgba(27, 67, 50, 0.04)`.
- **Layer 2 (Floating System Telemetry & Overlays)**: Surface `#0F172A` with `rgba(255, 255, 255, 0.08)` hairline border, or `#FFFFFF` with `box-shadow: 0 4px 20px -2px rgba(15, 23, 42, 0.08)`.
- **Layer 3 (Modals, Action Overrides, Emergency Water Gauges)**: Surface `#FFFFFF`, border `#CBD5E1`, `box-shadow: 0 12px 32px -4px rgba(15, 23, 42, 0.16)`.

## Shapes

The design system maintains a disciplined curvature index of **`2` (Rounded)**. 

- Interactive controls, status badges, metric indicators, and inputs apply a baseline radius of `0.5rem` (8px).
- Complex analytical containers, floating map inspectors, and bottom sheets scale up to `1rem` (16px) to comfortably encapsulate internal tabular and metric micro-components.
- Small indicator pills, sensor pulse dots, and telemetry status chips utilize fully rounded capsules (`9999px`) to immediately separate qualitative status labels from quantitative geometric cards.

## Components

### Buttons & Operational Triggers
- **Primary Field Action Button**: Solid `#1B4332`, text `#FFFFFF`, hover `#2D6A4F`, height 40px (desktop) / 48px (mobile). Font: 14px Weight 600.
- **Hydro Actuation Button (Irrigate Now)**: Solid `#0284C7`, text `#FFFFFF`, hover `#0369A1`, focusing telemetry to active irrigation valve controls.
- **Ghost/Tertiary Controls**: Background transparent, text `#1B4332`, active background `#DCFCE7`.

### Status Badges & Decision Chips
- **Status Indicator Badges**: Built with a 6px circular dot indicator coupled with uppercase label text (`label-sm`).
  - *Đủ ẩm (Optimal)*: Background `#DCFCE7`, text `#16A34A`, border 1px solid `#86EFAC`.
  - *Cần theo dõi (Watch)*: Background `#FEF3C7`, text `#D97706`, border 1px solid `#FDE68A`.
  - *Cần tưới (Irrigate)*: Background `#FEE2E2`, text `#DC2626`, border 1px solid `#FCA5A5`.

### Sensor Metric Cards
- White background (`#FFFFFF`), 1px border (`#E2E8F0`), padding `1rem`.
- Layout: Icon + Metric Label (top), large numerical reading in `JetBrains Mono` at 24px weight 600, delta indicator with historical trendsparkline (bottom).

### System Telemetry Bar (Floating Top or Bottom Banner)
- Background: Dark Obsidian `#0F172A` with 90% opacity and `backdrop-filter: blur(8px)`.
- Content: Horizontal layout holding network health (LoRaWAN/4G), active base stations, regional average soil moisture, and current river salinity level at sluice gates.
- Typography: Inverted text `#F8FAFC`, data values highlighted in `#38BDF8`.

### Decision Banner (The 3rd Tier Component)
- High-salience block placed at the terminal edge of plot inspectors.
- Critical state: `#FEF2F2` background, 2px solid `#DC2626` left accent border, containing irrigation dosage calculation (e.g., "Tưới bổ sung: 25 mm - Tương đương 250 m³/ha").

### Form Fields & Controls
- Input fields apply `#FFFFFF` fill with 1px `#CBD5E1` border, expanding to 2px `#0284C7` ring focus state.
- Checkboxes and toggles for active sensor layers feature crisp green/blue activation fills with zero tactile gradient.