# `tpl-lombardia-mcp`

Server **Model Context Protocol (MCP)** open-source per il Trasporto Pubblico Locale (TPL) della **Lombardia**, di **Milano** e del **servizio ferroviario regionale, suburbano e nazionale** (Trenord, FerrovieNord, TILO, Trenitalia, Italo).

Consente a client e assistenti AI compatibili con MCP (Claude Desktop, Cursor, Antigravity, ecc.) di interrogare direttamente fonti pubbliche verificate senza autenticazione:

- **Tutta la Lombardia (intermodale)**: pianificazione viaggi porta-a-porta, ricerca fermate/linee/località, fermate vicine e quadri orari di fermata tramite l'API ufficiale **Muoversi in Lombardia** (`/planner/api`), che aggrega tutti i 6 bacini TPL lombardi, treni, tram, metro, traghetti e funivie.
- **Treni in tempo reale e pianificazione**: tabelloni partenze/arrivi e stato treno live (ritardi, binari programmati/effettivi, soppressioni, rilevamenti fermata per fermata) su **tutta la rete RFI, Trenord e FerrovieNord** via **ViaggiaTreno**, stato e severità delle **42 direttrici Trenord**, soluzioni e tariffe via **LeFrecce BFF**.
- **Bus provinciali in tempo reale**: feed **GTFS-RT** (`TripUpdates` + `VehiclePositions`) per 5 operatori lombardi tramite **BusOne Proxy** (`arriva`, `brescia`, `autoguidovie`, `starmobility`, `asf`) e tempi d'attesa nativi per **APAM Mantova**.
- **Milano ATM, BikeMi e avvisi unificati**: stato live delle linee **Metro M1–M5**, banner avvisi e RSS Infomobilità ATM, disponibilità live **BikeMi** (GBFS v2.3: bici, e-bike e stalli), RSS **Autoguidovie** (6 aree lombarde), avvisi **Navigazione Laghi** e **Muoversi in Lombardia**.
- **Motore GTFS statico ("efemeridi" / calendari)**: download *lazy* su richiesta con cache **SQLite** locale atomica (nessun download pesante all'avvio del server), supporto completo a `calendar.txt`, `calendar_dates.txt` (aggiunte/rimozioni), espansione `parent_station` (`location_type=1`), corse oltre la mezzanotte (`>=24:00:00`), finestre a cavallo della mezzanotte (`23:00`–`01:00`), `route_type` estesi (es. `101` Alta Velocità) e validazione condizionale `ETag`/`If-Modified-Since` (`304 Not Modified`).

> **Nota sulla trasparenza**: questo server utilizza esclusivamente endpoint pubblici e feed open-data verificati. Non aggira WAF (Akamai/Barracuda), sistemi anti-bot, payload cifrati o ecosistemi con registrazione obbligatoria (es. Regione Lombardia E015). Tutte le limitazioni sono documentate nella [Tabella di Copertura Operatori](#tabella-di-copertura-operatori-lombardia-cosa-cè-e-cosa-manca).

---

## Requisiti e Installazione

- **Python**: `>= 3.11`
- **Gestore consigliato**: [`uv`](https://docs.astral.sh/uv/) (nessuna dipendenza binaria aggiuntiva oltre a `mcp` e `httpx`; SQLite, ZIP, XML/HTML e fusi orari `Europe/Rome` usano la libreria standard Python).

### Esecuzione diretta da GitHub (`uvx`)

```bash
uvx --from git+https://github.com/cavallium/tpl-lombardia-mcp tpl-lombardia-mcp
```

### Esecuzione da clone locale (`uv run`)

```bash
git clone https://github.com/cavallium/tpl-lombardia-mcp.git
cd tpl-lombardia-mcp
uv sync
uv run tpl-lombardia-mcp
# oppure:
uv run python -m tpl_lombardia_mcp
```

### Configurazione Client MCP (Claude Desktop, Cursor, Antigravity)

#### Con `uvx` (senza clonare il repository)

```json
{
  "mcpServers": {
    "tpl-lombardia": {
      "command": "uvx",
      "args": [
        "--from",
        "git+https://github.com/cavallium/tpl-lombardia-mcp",
        "tpl-lombardia-mcp"
      ],
      "env": {
        "TPL_LOMBARDIA_ENABLE_BUSONE": "1"
      }
    }
  }
}
```

#### Da directory locale con `uv run`

```json
{
  "mcpServers": {
    "tpl-lombardia": {
      "command": "uv",
      "args": [
        "run",
        "--directory",
        "/percorso/a/tpl-lombardia-mcp",
        "tpl-lombardia-mcp"
      ],
      "env": {
        "TPL_LOMBARDIA_ENABLE_BUSONE": "1"
      }
    }
  }
}
```

---

## Variabili d'Ambiente

| Variabile | Default | Descrizione |
|---|---|---|
| `TPL_LOMBARDIA_CACHE_DIR` | `$XDG_CACHE_HOME/tpl-lombardia-mcp` (oppure `~/.cache/tpl-lombardia-mcp`) | Directory locale per gli indici SQLite dei feed GTFS scaricati *on-demand*. |
| `TPL_LOMBARDIA_ENABLE_BUSONE` | `1` (`true`) | Abilita i feed statici e GTFS-RT serviti tramite **BusOne Proxy** (con header hardcoded `X-BusOne-Use: personal`). Impostare a `0` (`false`) in contesti **commerciali** o per disabilitare globalmente tutti i feed via BusOne (inclusi `arriva` e `italo`) usando esclusivamente fonti ufficiali/native. |
| `TPL_LOMBARDIA_GTFS_TTL_HOURS` | `24.0` | Validità (in ore) della cache GTFS prima del controllo condizionale `ETag`/`If-Modified-Since` verso l'upstream (`0` forza il controllo ad ogni uso). |
| `TPL_LOMBARDIA_HTTP_TIMEOUT` | `20.0` | Timeout HTTP (in secondi) per le chiamate API JSON/HTML/RSS. |
| `TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT` | `120.0` | Timeout HTTP (in secondi) per il download in streaming degli archivi GTFS ZIP. |

---

## Tool MCP Disponibili (15 Tool)

Tutte le date/ore senza fuso orario vengono interpretate in **`Europe/Rome`** (CET/CEST). Formati data/ora accettati:
- **Muoversi, Rail (`get_station_board`, `plan_rail_trip`) e APAM (`get_apam_realtime`)**: `date` in formato `YYYY-MM-DD` o `DD/MM/YYYY`; `time` in formato `HH:MM` o `HH:MM:SS`.
- **`gtfs_stop_ephemeris`**: `date` in formato `YYYY-MM-DD` o `YYYYMMDD`; `start_time`/`end_time` in `00:00`–`23:59[:59]` (o `24:00[:00]`), supportando finestre a cavallo della mezzanotte (`end_time < start_time`, es. `23:00`–`01:00`, che includono automaticamente le corse GTFS notturne `>=24:00:00`), con finestra di default `start_time + 2h` se `end_time` è omesso.

Gli errori upstream o di input vengono sempre restituiti come JSON strutturato `{"error": ...}` senza traceback grezzi.

| # | Tool | Dominio / Fonte | Descrizione e parametri principali |
|---|---|---|---|
| 1 | `list_coverage` | `config` + `gtfs` | Restituisce la matrice di copertura degli operatori lombardi, lo stato runtime di BusOne, l'elenco dei 10 feed GTFS e dei 5 feed GTFS-RT con lo stato della cache locale (`include_cache_status=True`). |
| 2 | `plan_lombardia_trip` | Muoversi in Lombardia | Pianifica itinerari intermodali in tutta la Lombardia (`origin`, `destination`, opz. `origin_lat`/`origin_lon`/`destination_lat`/`destination_lon`, `date`, `time`, `arrival_mode=False`, `modes`, `max_distance_m=1000`, `limit=5`). |
| 3 | `search_lombardia_stops` | Muoversi in Lombardia | Cerca fermate (`stops`), linee (`lines`), località (`localities`) o fermate vicine a coordinate (`nearby`) (`query`, `kind="stops"`, `lat`, `lon`, `max_distance_m=500`, `modes`, `limit=15`). |
| 4 | `get_lombardia_stop_timetable` | Muoversi in Lombardia | Restituisce le prossime partenze programmate da qualsiasi fermata lombarda (`stop`, opz. `lat`/`lon`, `date`, `time`, `modes`, `max_distance_m=500`, `limit=25`). |
| 5 | `search_rail_stations` | ViaggiaTreno + Trenord | Ricerca per sottostringa (accent-folded) sul registro unificato di stazioni Trenord (584) + RFI Lombardia (345), con fallback nazionale per prefisso ViaggiaTreno per stazioni fuori Lombardia; restituisce `station_id` (`Sxxxxx`), coordinate, direttrici e zona tariffaria STIBM (`query`, `limit=15`). |
| 6 | `get_station_board` | ViaggiaTreno | Tabellone live partenze o arrivi per stazione (codice `Sxxxxx` o nome con disambiguazione) con ritardi, binari programmati/effettivi e soppressioni (`station`, `board_type="departures"\|"arrivals"`, `date`, `time`, `limit=20`). |
| 7 | `get_train_status` | ViaggiaTreno | Tracciamento live di un treno Trenord, FerrovieNord o Trenitalia per numero: ritardo, ultimo rilevamento e progressione fermata per fermata (`train_number`, opz. `origin_station_id`). |
| 8 | `plan_rail_trip` | LeFrecce BFF | Pianifica viaggi ferroviari con orari e tariffe (Trenitalia + Trenord/FNM, incluso Malpensa Express) (`origin`, `destination`, `date`, `time`, `adults=1`, `regional_only=False`, `direct_only=False`, `limit=5`). |
| 9 | `get_trenord_direttrici` | Trenord | Stato di circolazione, codice severità e news ufficiali sulle 42 direttrici Trenord (`query`, `alerts_only=False`, `news_limit=3`). |
| 10 | `get_bus_realtime` | BusOne GTFS-RT | Feed live GTFS-RT per `operator` in `{arriva, brescia, autoguidovie, starmobility, asf}` con `data_type="both"\|"trip_updates"\|"vehicle_positions"`, filtrabile per `route_id`, `stop_id`, `trip_id` o raggio GPS (`lat`, `lon`, `radius_km` filtrano `vehicle_positions`; `limit=25`). |
| 11 | `get_apam_realtime` | APAM Mantova | Risolve automaticamente il codice fermata APAM Mantova e restituisce i countdown live degli autobus in arrivo (`stop`, `date`, `time`, `limit=20`). |
| 12 | `get_bikemi_stations` | BikeMi GBFS v2.3 | Disponibilità live di bici, e-bike e stalli liberi nelle stazioni BikeMi di Milano (`query`, `lat`, `lon`, `radius_km=1.0`, `limit=15`). |
| 13 | `get_lombardia_alerts` | Aggregatore multi-fonte | Raccoglie in parallelo gli avvisi da `sources` (sottoinsieme di `atm`, `trenord`, `autoguidovie`, `navigazione_laghi`, `muoversi`) incluso stato live Metro ATM M1–M5 (`lang="it"\|"en"`, `limit_per_source=10`). |
| 14 | `gtfs_search` | Motore GTFS locale | Cerca fermate (`stops`) o linee (`routes`) in uno dei 10 feed GTFS statici scaricati *on-demand* (`feed_id`, `kind="stops"\|"routes"`, `query`, `lat`, `lon`, `radius_km=1.0`, `limit=20`, `refresh=False`). |
| 15 | `gtfs_stop_ephemeris` | Motore GTFS locale | Calcola le partenze esatte (efemeridi/calendario) a una fermata per data (`YYYY-MM-DD` o `YYYYMMDD`) e finestra oraria (default `start_time + 2h`), con supporto a `parent_station` e corse notturne/oltre la mezzanotte (`feed_id`, `stop`, `date`, `start_time`, `end_time`, `route_short_name`, `limit=30`, `refresh=False`). |

### Catalogo Feed GTFS Statici (`feed_id`)

| `feed_id` | Operatore / Copertura | Fonte | Richiede BusOne | Uso commerciale |
|---|---|---|---|---|
| `atm` | ATM Milano (Metro M1–M5, tram, bus) | Comune di Milano / AMAT (`dati.comune.milano.it`) | No | Sì (CC BY 4.0) |
| `trenord` | Trenord, TILO, FerrovieNord | Regione Lombardia (`dati.lombardia.it`) | No | Sì (CC BY 4.0) |
| `varesine` | Autolinee Varesine / CTPI / Castano Turismo | CTPI / Varesine (`ctpi.it` → `varesine.it`) | No | Sì (Pubblico) |
| `arriva` | Arriva Italia Lombardia (SAB BG, SIA/SAIA BS, KM CR, Lecco) | BusOne Proxy | Sì | Sì (con attribuzione) |
| `italo` | Italo NTV (Alta Velocità, `route_type=101`) | BusOne Proxy | Sì | Sì (con attribuzione) |
| `brescia` | Brescia Trasporti / Brescia Mobilità (Metro + Bus) | BusOne Proxy | Sì | **No** (solo personale/no-profit) |
| `autoguidovie` | Autoguidovie Lombardia (MI SE/SW, MB, CR, Crema, PV, Paderno) | BusOne Proxy | Sì | **No** (solo personale/no-profit) |
| `starmobility` | STAR Mobility (Lodi, Milano, Pavia) | BusOne Proxy | Sì | **No** (solo personale/no-profit) |
| `asf` | ASF Autolinee (Como) | BusOne Proxy | Sì | **No** (solo personale/no-profit) |
| `trenitalia` | Trenitalia Nazionale (da CCISS NAP) | BusOne Proxy | Sì | **No** (solo personale/no-profit) |

---

## Tabella di Copertura Operatori Lombardia (Cosa c'è e cosa manca)

Copertura verificata empiricamente per tutti i **6 Bacini TPL della Lombardia**, la rete **ferroviaria**, la **navigazione sui laghi**, le **funicolari/funivie** e la **micromobilità**:

| Bacino / Area | Operatore | Pianificatore Intermodale & Orari (Muoversi) | GTFS Statico (Efemeridi / Calendari) | Real-Time Live | Avvisi Servizio | Cosa manca / Motivo tecnico |
|---|---|---|---|---|---|---|
| **MI / MB / LO / PV** | **ATM Milano** (Metro M1–M5, Tram, Bus) | ✅ Completo | ✅ Ufficiale (`atm`, CC BY 4.0) | 🟡 Parziale (stato live Metro M1–M5 via `atm.it`) | ✅ Completo (`alert.atm.it`, stato Metro, RSS Infomobilità) | Tempi d'attesa live alle fermate di superficie non disponibili: **GiroMilano** è bloccato da **Akamai EdgeSuite WAF (HTTP 403)**; le API real-time ATM su **E015** richiedono registrazione SPID/CIE/CNS, approvazione TMB e credenziali. |
| **MI / MB / LO / PV** | **Autoguidovie** (MI Sud-Est/Sud-Ovest, Monza Brianza, Pavia, Paderno) | ✅ Completo | ✅ Via BusOne (`autoguidovie`) | ✅ Via BusOne GTFS-RT (`autoguidovie`: TripUpdates + VehiclePositions) | ✅ Completo (6 feed RSS con tag `<linea>`: `cremona`, `milanosudest`, `monzabrianza`, `crema`, `paderno`, `milanosudovest` + Muoversi; Pavia si appoggia agli avvisi Muoversi anziché a un feed RSS Autoguidovie dedicato) | Il portale `agenziatpl.it` indica i GTFS Autoguidovie come non ancora disponibili. Il feed BusOne richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1` ed è limitato ad uso **personale/non commerciale/no-profit**. |
| **MI / MB / LO / PV** | **STAR Mobility** (Lodi, Milano, Pavia) | ✅ Completo | ✅ Via BusOne (`starmobility`) | ✅ Via BusOne GTFS-RT (`starmobility`) | 🟡 Parziale (avvisi Muoversi) | Il link Nextcloud ufficiale su `usbshare.agenziatpl.it` restituisce **HTTP 503 Service Unavailable** (oltre a token instabili ad ogni aggiornamento). Il feed BusOne è limitato ad uso personale/non commerciale. |
| **MI / MB / LO / PV** | **Movibus, NET (Nord Est Trasporti), STAV, AirPullman, STIE** | ✅ Completo (fermate, orari, routing) | ❌ Assente | ❌ Assente | 🟡 Parziale (avvisi Muoversi) | I download GTFS su `usbshare.agenziatpl.it` rispondono **HTTP 503** con token instabili; STIE è indicata come non disponibile su `agenziatpl.it`. Movibus, NET, STAV (parziale) e STIE esistono solo come XML **NeTEx Livello 1** su CCISS NAP; **AirPullman** è assente sia da CCISS NAP che da BusOne. |
| **Bergamo** | **ATB Bergamo & TEB Tram T1** (incl. Funicolari Città Alta e San Vigilio) | ✅ Completo (fermate, orari, routing) | ❌ Assente | ❌ Assente | 🟡 Parziale (avvisi Muoversi) | Il sito `atb.bergamo.it` è protetto da challenge anti-bot **Barracuda** (`barracuda.js`); l'API ufficiale *Orari partenze ATB 2.0* è dietro registrazione **E015**. Gli orari statici esistono solo in formato **NeTEx Livello 1** su CCISS NAP. |
| **Bergamo** | **Arriva Italia / SAB** (Bergamo Trasporti Est/Ovest/Sud) | ✅ Completo | ✅ Via BusOne (`arriva`, uso commerciale OK) | ✅ Via BusOne GTFS-RT (`arriva`) | 🟡 Parziale (avvisi Muoversi) | Richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1` per GTFS/GTFS-RT. I partner consortili minori (es. TBSO/Locatelli) pubblicano solo NeTEx su CCISS NAP. |
| **Brescia** | **Brescia Trasporti / Brescia Mobilità** (Metro + Bus) | ✅ Completo | ✅ Via BusOne (`brescia`) | ✅ Via BusOne GTFS-RT (`brescia`) | 🟡 Parziale (avvisi Muoversi) | L'accesso diretto a `www.bresciamobilita.it` è bloccato da **Akamai EdgeSuite WAF (HTTP 403)**. BusOne fornisce GTFS e GTFS-RT funzionanti (uso personale/non commerciale/no-profit). |
| **Brescia** | **Arriva Italia / SIA-SAIA** (Trasporti Brescia Nord/Sud) | ✅ Completo | ✅ Via BusOne (`arriva`, uso commerciale OK) | ✅ Via BusOne GTFS-RT (`arriva`) | 🟡 Parziale (avvisi Muoversi) | Richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1`. Gli orari Trasporti Brescia Nord/Sud sono presenti anche come NeTEx Livello 1 su CCISS NAP. |
| **Como / Lecco / Varese** | **ASF Autolinee** (Como) | ✅ Completo | ✅ Via BusOne (`asf`) | ✅ Via BusOne GTFS-RT (`asf`) | 🟡 Parziale (avvisi Muoversi) | Lo ZIP GTFS ufficiale sul portale dell'Agenzia CLV (`tplcomoleccovarese.it`) è fermo all'orario invernale 2025–2026 (scaduto). Il feed aggiornato via BusOne è per uso personale/non commerciale. |
| **Como / Lecco / Varese** | **Autolinee Varesine / CTPI & Castano Turismo** (Varese) | ✅ Completo | ✅ Ufficiale (`varesine`, `ctpi.it` → `varesine.it`) | ❌ Assente | 🟡 Parziale (avvisi Muoversi) | Nessuna API pubblica in tempo reale esposta dall'operatore. |
| **Como / Lecco / Varese** | **Linee Lecco, Arriva Lecco / Addabus, FNMA, AMSC (Gallarate), SACO** | ✅ Completo (fermate, orari, routing) | 🟡 Parziale (Arriva Lecco via BusOne `arriva`) | 🟡 Parziale (Arriva Lecco via BusOne `arriva`) | 🟡 Parziale (avvisi Muoversi) | Tutti gli 8 ZIP GTFS pubblicati dall'Agenzia CLV (`tplcomoleccovarese.it`) sono **scaduti** (invernale 2025–2026, date fine gennaio–agosto 2026). Orari aggiornati disponibili solo come **NeTEx Livello 1** su CCISS NAP; nessun feed real-time pubblico per Linee Lecco, FNMA, AMSC e SACO. |
| **Cremona / Mantova** | **APAM Mantova** | ✅ Completo (fermate, orari, routing) | ❌ Assente | ✅ Nativo (`get_apam_realtime`: fermate e arrivi live) | 🟡 Parziale (avvisi Muoversi) | Nessun archivio GTFS ZIP pubblico: gli orari statici sono pubblicati solo come **NeTEx Livello 1** su CCISS NAP. |
| **Cremona / Mantova** | **Arriva Italia / KM Cremona & Autoguidovie** (Cremona, Crema) | ✅ Completo | ✅ Via BusOne (`arriva` + `autoguidovie`) | ✅ Via BusOne GTFS-RT (`arriva` + `autoguidovie`) | ✅ Completo (RSS Autoguidovie Cremona/Crema + Muoversi) | Richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1` (`arriva` commerciale OK; `autoguidovie` personale/non commerciale). |
| **Sondrio** | **STPS Sondrio & Automobilistica Perego** | ✅ Completo (fermate, orari, routing) | ❌ Assente | ❌ Assente | 🟡 Parziale (avvisi Muoversi) | Nessun GTFS ZIP pubblico e nessuna API real-time; orari statici disponibili solo in formato **NeTEx Livello 1** su CCISS NAP. |
| **Ferroviario Regionale** | **Trenord, TILO & FerrovieNord** (S1–S13, RE, R, Malpensa Express, Brescia–Iseo–Edolo) | ✅ Completo (Muoversi + LeFrecce BFF con tariffe) | ✅ Ufficiale (`trenord`, CC BY 4.0, `dati.lombardia.it`) | ✅ Nativo (ViaggiaTreno tabelloni e stato treni RFI + FNM; 42 direttrici Trenord) | ✅ Completo (stato/severità/news direttrici Trenord + Muoversi) | Il feed GTFS-RT v2.0 di Trenord su **E015** richiede registrazione/JWT e `/mia/bff/train` usa payload cifrati AES (non decifrati). **ViaggiaTreno** copre nativamente i treni Trenord/FNM senza autenticazione, ma `viaggiatreno.it` può occasionalmente applicare rate-limiting o blocchi Akamai **HTTP 403** su IP cloud/automatizzati (in tal caso `search_rail_stations` degrada automaticamente a Trenord `/store-api/stations`, mentre `plan_rail_trip`, `get_trenord_direttrici` e `gtfs_stop_ephemeris("trenord")` continuano a funzionare). |
| **Ferroviario Nazionale** | **Trenitalia** (Frecciarossa, InterCity, EuroCity, Regionali) | ✅ Completo (LeFrecce BFF con tariffe + Muoversi) | ✅ Via BusOne (`trenitalia`, da CCISS NAP) | ✅ Nativo (ViaggiaTreno tabelloni e stato treni) | 🟡 Parziale (avvisi treno ViaggiaTreno + Muoversi) | Il GTFS statico via BusOne richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1` (uso personale/non commerciale); `viaggiatreno.it` può occasionalmente rispondere **HTTP 403** (Akamai) su IP cloud/automatizzati, mentre pianificazione e tariffe via `plan_rail_trip` (LeFrecce) continuano a funzionare nativamente anche con BusOne disabilitato. |
| **Alta Velocità** | **Italo NTV** | ❌ Assente | ✅ Via BusOne (`italo`, uso commerciale OK, `route_type=101`) | ❌ Assente | ❌ Assente | Non integrato in RFI ViaggiaTreno né in LeFrecce/Muoversi; orari statici disponibili via BusOne (`italo`). |
| **Laghi Lombardi** | **Navigazione Laghi** (Como, Maggiore, Garda) & **Navigazione Lago d'Iseo** | ✅ Completo (Muoversi modalità `ferry` / `5`) | ❌ Assente | ❌ Assente | ✅ Completo (WP REST `navigazionelaghi.it/wp-json/wp/v2/avvisi` per Como, Maggiore, Garda) | Nessuna API pubblica GPS/real-time per i battelli. **Lago di Como** e **Lago di Garda** non pubblicano alcun feed GTFS né NeTEx (solo orari web/PDF); Lago d'Iseo e Lago Maggiore hanno solo **NeTEx Livello 1** su CCISS NAP. |
| **Funicolari, People Mover, Bike Sharing** | **BikeMi Milano**, Funicolari (Como–Brunate, Varese Sacro Monte, Bergamo), **MeLA** San Raffaele & Funivie alpine | 🟡 Parziale (Muoversi modalità `cableway` / `6` ove integrata) | ❌ Assente | 🟡 Parziale (✅ **BikeMi Milano** live GBFS v2.3; ❌ funicolari/funivie) | 🟡 Parziale (avvisi Muoversi) | Funicolari Como–Brunate, Varese Sacro Monte, ATM MeLA San Raffaele e funivie alpine (Piani d'Erna, Argegno–Pigra) non espongono GTFS o API real-time aperte (le funicolari di Bergamo sono incluse solo nel NeTEx ATB su CCISS NAP). |

> **Nota sul futuro open-data — CCISS NAP NeTEx Livello 1**: il Punto di Accesso Nazionale italiano (**CCISS NAP MMTIS**, `https://www.cciss.it/nap/mmtis/`) espone pubblicamente **50 dataset lombardi** in formato XML gzippato **NeTEx Profilo Italiano Livello 1** (tra cui ATB Bergamo + Funicolari, TEB T1, APAM Mantova, STPS Sondrio, Perego, Navigazione Lago d'Iseo, Linee Lecco, Movibus, NET, STAV, STIE). In questa versione la copertura di questi operatori è affidata all'API ufficiale Muoversi in Lombardia per evitare la complessità di un parser NeTEx XML; l'ingestione NeTEx rappresenta una possibile estensione futura.

---

## Licenze e Attribuzioni Dati

### Licenza del codice
Il codice sorgente di `tpl-lombardia-mcp` è rilasciato con licenza **[MIT](LICENSE)**.

### Attribuzioni obbligatorie e condizioni dei dati di terze parti
L'utilizzo dei dati restituiti dal server è soggetto alle licenze dei rispettivi editori:

- **Comune di Milano / AMAT / ATM** (feed GTFS `atm` da `dati.comune.milano.it`): licenza **Creative Commons Attribution 4.0 International (CC BY 4.0)**.
- **Regione Lombardia Open Data / Trenord** (feed GTFS `trenord` da `dati.lombardia.it`): licenza **Creative Commons Attribution 4.0 International (CC BY 4.0)**.
- **Autolinee Varesine / CTPI** (feed GTFS `varesine`): dati pubblici dell'operatore.
- **BusOne Proxy (`https://busone.app`)** — **attribuzione obbligatoria**: ogni utilizzo dei feed serviti tramite BusOne (`arriva`, `italo`, `brescia`, `autoguidovie`, `starmobility`, `asf`, `trenitalia`) deve citare **`BusOne (https://busone.app)`** insieme all'**operatore originale** (già incluso nel campo `attribution` di ogni risposta dei tool). In questo server gli header `X-BusOne-Client` e `X-BusOne-Use: personal` sono **hardcoded** (non è presente una modalità header commerciale configurabile).
  - **Uso personale / non commerciale / no-profit**: gratuito su tutti i feed BusOne (`TPL_LOMBARDIA_ENABLE_BUSONE=1`, valore predefinito).
  - **Uso commerciale**: lato licenza upstream BusOne, solo `arriva` e `italo` consentono l'uso commerciale gratuito con attribuzione, mentre `brescia`, `autoguidovie`, `starmobility`, `asf` e `trenitalia` sono riservati all'uso personale/non commerciale/ONG salvo accordo diretto con BusOne. Tuttavia, poiché `X-BusOne-Use: personal` è hardcoded in questo server e **`TPL_LOMBARDIA_ENABLE_BUSONE=0` disabilita globalmente tutti i feed via BusOne (inclusi `arriva` e `italo`)**, in contesti commerciali occorre impostare `TPL_LOMBARDIA_ENABLE_BUSONE=0` (oppure configurare/stipulare una licenza commerciale dedicata con BusOne): disabilitando BusOne restano pienamente operativi tutti i tool ufficiali e nativi (Muoversi in Lombardia, ViaggiaTreno, Trenord direttrici, LeFrecce, APAM Mantova, BikeMi, Avvisi ATM/Autoguidovie/Navigazione Laghi e GTFS ufficiali `atm`, `trenord`, `varesine`).

---

## Sviluppo e Test

```bash
# Installa dipendenze di runtime e sviluppo
uv sync --dev

# Esegue la suite completa di test deterministici (100% mock via httpx.MockTransport, zero chiamate di rete)
uv run pytest -v

# Controllo statico e linting con Ruff
uv run ruff check src tests
```
