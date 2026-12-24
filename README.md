# `tpl-lombardia-mcp`

Server **Model Context Protocol (MCP)** open-source per il Trasporto Pubblico Locale (TPL) della **Lombardia**, di **Milano** e del **servizio ferroviario regionale, suburbano e nazionale** (Trenord, FerrovieNord, TILO, Trenitalia, Italo).

Consente a client e assistenti AI compatibili con MCP (Claude Desktop, Cursor, Antigravity, ecc.) di interrogare direttamente fonti pubbliche verificate senza autenticazione:

- **Tutta la Lombardia (intermodale)**: pianificazione viaggi porta-a-porta, ricerca fermate/linee/località, fermate vicine e quadri orari di fermata tramite l'API ufficiale **Muoversi in Lombardia** (`/planner/api`), che aggrega tutti i 6 bacini TPL lombardi, treni, tram, metro, traghetti e funivie.
- **Treni in tempo reale e pianificazione**: tabelloni partenze/arrivi e stato treno live (ritardi, binari programmati/effettivi, soppressioni, rilevamenti fermata per fermata) su **tutta la rete RFI, Trenord e FerrovieNord** via **ViaggiaTreno**, stato e severità delle **42 direttrici Trenord**, soluzioni e tariffe via **LeFrecce BFF**.
- **Bus provinciali in tempo reale**: feed **GTFS-RT** (`TripUpdates` + `VehiclePositions`) per 5 operatori lombardi tramite **BusOne Proxy** (`arriva`, `brescia`, `autoguidovie`, `starmobility`, `asf`) e tempi d'attesa nativi per **APAM Mantova** (`wait_duration`, `countdown_str`, `estimated_arrival_time`, `estimated_arrival_datetime` ISO-8601 con fuso `Europe/Rome`, `"count"`).
- **Milano ATM, BikeMi e avvisi unificati**: stato live delle linee **Metro M1–M5**, banner avvisi e RSS Infomobilità ATM, disponibilità live **BikeMi** (GBFS v2.3: bici, e-bike e stalli), RSS **Autoguidovie** (6 aree lombarde), avvisi **Navigazione Laghi** e **Muoversi in Lombardia**.
- **Motore GTFS statico ("efemeridi" / calendari)**: download *lazy* su richiesta con cache **SQLite** locale immutabile (file `.sqlite` immutabile con sidecar atomico `.sqlite.meta.json` e file-lock per feed `.sqlite.lock`, nessun download pesante all'avvio del server), supporto completo a `calendar.txt`, `calendar_dates.txt` (aggiunte/rimozioni), risoluzione per `stop_id` / `stop_code` / nome, espansione `parent_station` (`location_type=1`), esclusione automatica dei capolinea/arrivi `pickup_type=1` (disattivabile con `include_arrivals=True`), corse oltre la mezzanotte (`>=24:00:00`), finestre a cavallo della mezzanotte (`23:00`–`01:00`), calcolo orari DST-aware (ancoraggio GTFS `mezzogiorno - 12h`), `route_type` estesi (es. `101` Alta Velocità) e validazione condizionale `ETag`/`If-Modified-Since` (`304 Not Modified`).

> **Nota sulla trasparenza**: questo server utilizza esclusivamente endpoint pubblici e feed open-data verificati. Non aggira WAF (Akamai/Barracuda), sistemi anti-bot, payload cifrati o ecosistemi con registrazione obbligatoria (es. Regione Lombardia E015). Tutte le limitazioni sono documentate nella [Tabella di Copertura Operatori](#tabella-di-copertura-operatori-lombardia-cosa-cè-e-cosa-manca).

---

## Requisiti e Installazione

- **Python**: `>= 3.11`
- **Gestore consigliato**: [`uv`](https://docs.astral.sh/uv/) (dipendenze runtime dirette: `mcp`, `httpx`, `pydantic`, `tzdata`; nessuna dipendenza binaria nativa aggiuntiva — SQLite, ZIP, XML/HTML e fusi orari `Europe/Rome` usano la libreria standard Python).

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
# opzioni CLI rapide (senza avviare il server stdio):
uv run tpl-lombardia-mcp --help
uv run tpl-lombardia-mcp --version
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
| `TPL_LOMBARDIA_CACHE_DIR` | `$XDG_CACHE_HOME/tpl-lombardia-mcp` (oppure `~/.cache/tpl-lombardia-mcp`) | Directory locale per gli indici SQLite dei feed GTFS scaricati *on-demand* (file `.sqlite` immutabile + sidecar atomico `.sqlite.meta.json` + file-lock per feed `.sqlite.lock`). |
| `TPL_LOMBARDIA_ENABLE_BUSONE` | `1` (`true`) | Abilita i feed statici e GTFS-RT serviti tramite **BusOne Proxy** (con header `X-BusOne-Use: personal` hardcoded, senza modalità header commerciale). Impostare a `0` (`false`) in contesti **commerciali** o per disabilitare globalmente tutti i feed via BusOne (inclusi `arriva` e `italo`, anche se BusOne upstream ne consente l'uso commerciale con attribuzione), usando esclusivamente fonti ufficiali/native. |
| `TPL_LOMBARDIA_GTFS_TTL_HOURS` | `24.0` | Validità (in ore, `0`–`87600`) della cache GTFS prima del controllo condizionale `ETag`/`If-Modified-Since` verso l'upstream (`0` forza il controllo ad ogni uso). |
| `TPL_LOMBARDIA_HTTP_TIMEOUT` | `20.0` | Timeout HTTP (in secondi, `> 0` e `<= 3600`) per le chiamate API JSON/HTML/RSS. |
| `TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT` | `120.0` | Timeout HTTP (in secondi, `> 0` e `<= 3600`) per il download in streaming degli archivi GTFS ZIP. |

---

## Tool MCP Disponibili (15 Tool)

Tutti i 15 tool espongono annotazioni MCP read-only (`ToolAnnotations`: `readOnlyHint=True`, `destructiveHint=False`, `idempotentHint=True`, `openWorldHint=True`).

Tutte le date/ore senza fuso orario vengono interpretate in **`Europe/Rome`** (CET/CEST) e tutte le date normalizzate nelle risposte (incluse `min_date`/`max_date` dei feed GTFS e il campo `date` di Muoversi e APAM) sono restituite in formato ISO **`YYYY-MM-DD`**. Formati data/ora accettati in input:
- **Tutti i tool con data (`Muoversi`, `Rail`, `APAM`, `gtfs_stop_ephemeris`)**: accettano `date` in formato `YYYY-MM-DD` o `DD/MM/YYYY` (stringhe vuote o `None` usano la data corrente a Roma).
- **`Muoversi`, `Rail` (`get_station_board`, `plan_rail_trip`) e `APAM` (`get_apam_realtime`)**: `time` in formato `HH:MM` o `HH:MM:SS` (default: ora corrente a Roma).
- **`gtfs_stop_ephemeris`**: oltre a `YYYY-MM-DD` e `DD/MM/YYYY`, `date` accetta anche `YYYYMMDD`; `start_time` vuoto/omesso usa l'ora corrente a Roma, mentre `end_time` vuoto/omesso usa `start_time + 2h` (entrambi accettano `00:00`–`23:59[:59]` o `24:00[:00]` e supportano finestre a cavallo della mezzanotte `end_time < start_time`, es. `23:00`–`01:00`, includendo automaticamente le corse GTFS notturne `>=24:00:00`).

### Schema Errori Unificato e Vincoli MCP

Gli errori upstream o di validazione input gestiti dal server vengono sempre restituiti come JSON strutturato uniforme senza traceback grezzi:

```json
{
  "error": {
    "error": "<messaggio descrittivo>",
    "source": "<sorgente>",
    "status_code": 500,
    "hint": "<suggerimento opzionale>"
  }
}
```

- Per gli errori di validazione input (`ValueError`), `"source"` è `"input"` (senza `"status_code"`).
- Per gli errori upstream (`UpstreamError`), `"source"` identifica la sorgente (es. `"busone"`, `"trenord"`, `"viaggiatreno"`, `"muoversi"`, `"apam"`, `"bikemi"`, `"gtfs"`) con `"status_code"` e `"hint"` opzionali.
- I **7 nomi di parametro** a vocabolario fisso (9 parametri di tool complessivi: `kind` su `search_lombardia_stops` e `gtfs_search`, `board_type`, `operator`, `data_type`, `lang`, `sources`, `feed_id` su `gtfs_search` e `gtfs_stop_ephemeris`) espongono vincoli `enum` nello schema JSON MCP.
- I parametri identificativi/codici `modes` (`list[str | int]`), `plan_rail_trip` (`origin`/`destination`: `str | int`), `get_train_status` (`train_number`: `str | int`), `get_bus_realtime` (`route_id`/`stop_id`/`trip_id`: `str | int | None`), `get_apam_realtime` (`stop`: `str | int`), `get_bikemi_stations` (`query`: `str | int | None`), `gtfs_search` (`query`: `str | int | None`) e `gtfs_stop_ephemeris` (`stop`: `str | int`, `route_short_name`: `str | int | None`) accettano sia stringhe che interi.
- Le risposte dei tool di ricerca, elenco e orari espongono buste di metadati con `"source"` e `"count"` insieme a `"total_matched"` (oppure `"total_available"` quando il troncamento a `limit` avviene lato client dopo il recupero upstream: `search_lombardia_stops(kind="nearby")`, `plan_lombardia_trip`, `get_lombardia_stop_timetable`, `get_station_board`), mentre gli endpoint limitati lato server (`search_lombardia_stops` con `kind != "nearby"`, `plan_rail_trip`) omettono un totale pre-limite e `get_trenord_direttrici` espone `"total_direttrici"`.
- Validazione rigorosa dei filtri geografici: `radius_km` ha default `None` (applica il default effettivo di `1.0` km su `get_bikemi_stations` e `gtfs_search` quando `lat`/`lon` sono presenti, mentre su `get_bus_realtime` omettere `radius_km` con `lat`/`lon` ordina `vehicle_positions` per distanza senza cutoff di raggio; `radius_km` viene rifiutato senza `lat`/`lon`, e `lat`/`lon`/`radius_km` vengono rifiutati nelle modalità non spaziali `kind="routes"` e `data_type="trip_updates"`), e `search_lombardia_stops` rifiuta `lat`/`lon`/`modes` quando `kind != "nearby"`.

| # | Tool | Dominio / Fonte | Descrizione e parametri principali |
|---|---|---|---|
| 1 | `list_coverage` | `config` + `gtfs` | Restituisce la matrice di copertura degli operatori lombardi, lo stato runtime di BusOne (`busone_enabled`, `busone_note`), l'elenco dei 5 feed GTFS-RT (`busone_rt_feeds`, completo di `license`, `attribution` e `commercial_allowed`) e dei 10 feed GTFS statici con eventuale stato della cache SQLite locale e limiti calendario ISO `YYYY-MM-DD` (`min_date`/`max_date`, `include_cache_status=True`). |
| 2 | `plan_lombardia_trip` | Muoversi in Lombardia | Pianifica itinerari intermodali in tutta la Lombardia e restituisce `date` in formato ISO `YYYY-MM-DD`, `"source"`, `"count"` e `"total_available"` (`origin`, `destination`, opz. `origin_lat`/`origin_lon`/`destination_lat`/`destination_lon`, `date`, `time`, `arrival_mode=False`, `modes` (`list[str \| int]`) tra `train`/`1`, `metro`/`2`, `bus`/`3`, `tram`/`4`, `ferry`/`5`, `cableway`/`6`, `max_distance_m=1000`, `limit=5`, max `20`). |
| 3 | `search_lombardia_stops` | Muoversi in Lombardia | Cerca fermate (`kind="stops"`), linee (`"lines"`), località (`"localities"`) o fermate vicine a coordinate (`"nearby"`). Parametri: `query`, `kind="stops"\|"lines"\|"localities"\|"nearby"`, `limit=15` (max `100`); `lat`, `lon`, `max_distance_m=500` e `modes` (`list[str \| int]`: `train`/`1`, `metro`/`2`, `bus`/`3`, `tram`/`4`, `ferry`/`5`, `cableway`/`6`) si applicano esclusivamente a `kind="nearby"` (`lat`, `lon` e `modes` vengono rifiutati se `kind != "nearby"`). |
| 4 | `get_lombardia_stop_timetable` | Muoversi in Lombardia | Restituisce le prossime partenze programmate da qualsiasi fermata lombarda con `date` in formato ISO `YYYY-MM-DD`, `"source"`, `"count"`, `"total_available"` ed eventuale lista `candidate_stops` quando la risoluzione per nome è ambigua (`stop`, opz. `lat`/`lon`, `date`, `time`, `modes` (`list[str \| int]`) tra `train`/`1`, `metro`/`2`, `bus`/`3`, `tram`/`4`, `ferry`/`5`, `cableway`/`6`, `max_distance_m=500`, `limit=25`, max `100`). |
| 5 | `search_rail_stations` | ViaggiaTreno + Trenord | Ricerca per sottostringa (accent-folded) sul registro unificato di stazioni Trenord (584) + RFI Lombardia (345), con fallback nazionale per prefisso ViaggiaTreno per stazioni fuori Lombardia; rifiuta `query` vuote o di soli spazi e restituisce `"source"`, `"count"`, `"total_matched"`, `station_id` (`Sxxxxx`), coordinate, direttrici e zona tariffaria STIBM (`query`, `limit=15`, max `100`). |
| 6 | `get_station_board` | ViaggiaTreno | Tabellone live partenze o arrivi per stazione (codice `Sxxxxx` o nome con disambiguazione) con ritardi, binari programmati/effettivi e soppressioni (`station`, `board_type="departures"\|"arrivals"`, `date`, `time`, `limit=20`, max `100`). |
| 7 | `get_train_status` | ViaggiaTreno | Tracciamento live di un treno Trenord, FerrovieNord o Trenitalia per numero: ritardo, ultimo rilevamento e progressione fermata per fermata (`train_number` (`str \| int`), opz. `origin_station_id`). |
| 8 | `plan_rail_trip` | LeFrecce BFF | Pianifica viaggi ferroviari con orari e tariffe (Trenitalia + Trenord/FNM, incluso Malpensa Express) (`origin` (`str \| int`), `destination` (`str \| int`), `date`, `time`, `adults=1` con range `1..20`, `regional_only=False`, `direct_only=False`, `limit=5`, max `20`). |
| 9 | `get_trenord_direttrici` | Trenord | Stato di circolazione, codice severità e news ufficiali sulle 42 direttrici Trenord (`query`, `alerts_only=False`, `news_limit=3`, range `0..20`). |
| 10 | `get_bus_realtime` | BusOne GTFS-RT | Feed live GTFS-RT per `operator` in `{arriva, brescia, autoguidovie, starmobility, asf}` con `data_type="both"\|"trip_updates"\|"vehicle_positions"`, `"source"`, `"count"` e `"total_matched"`, filtrabile per `route_id` (`str \| int \| None`), `stop_id` (`str \| int \| None`), `trip_id` (`str \| int \| None`) o prossimità GPS (`lat` e `lon` con `radius_km=None` ordinano `vehicle_positions` per distanza senza cutoff di raggio, mentre `radius_km` con `> 0` e `<= 500` filtra entro il raggio richiesto e richiede `lat`/`lon`; tutti rifiutati con `data_type="trip_updates"`; `stop_time_updates` è limitato a 10 fermate per corsa nelle ricerche multi-corsa e fino a 200 filtrando su singolo `trip_id`; `limit=25`, max `100`). |
| 11 | `get_apam_realtime` | APAM Mantova | Risolve automaticamente la fermata APAM Mantova, restituisce l'oggetto `stop` normalizzato con coordinate `lat`/`lon`, la data ISO `YYYY-MM-DD`, `"source"`, `"count"`, `"total_matched"` e i passaggi live con `wait_duration`, `countdown_str`, `estimated_arrival_time`, `estimated_arrival_datetime` (ISO-8601 con fuso `Europe/Rome`) (`stop` (`str \| int`), `date`, `time`, `limit=20`, max `100`). |
| 12 | `get_bikemi_stations` | BikeMi GBFS v2.3 | Disponibilità live di bici, e-bike e stalli liberi nelle stazioni BikeMi di Milano (`query` (`str \| int \| None`), `lat`, `lon`, `radius_km=None` con `> 0` e `<= 500`, default effettivo `1.0` km quando `lat`/`lon` sono forniti e rifiutato senza coordinate, `limit=15`, max `100`; espone `status_available`, `"source"`, `"count"` e `"total_matched"`). |
| 13 | `get_lombardia_alerts` | Aggregatore multi-fonte | Raccoglie in parallelo gli avvisi da `sources` (lista con `enum` su `atm`, `trenord`, `autoguidovie`, `navigazione_laghi`, `muoversi`) incluso stato live Metro ATM M1–M5 (`lang="it"\|"en"` — con `lang="en"` legge la pagina inglese `/en/Pages/default.aspx` per lo stato Metro ATM oltre al banner avvisi inglese; `limit_per_source=10`, max `100`, con Trenord `news_limit` fino a `min(20, limit_per_source)` e lista top-level `"errors"` per eventuali errori parziali di singole sorgenti). |
| 14 | `gtfs_search` | Motore GTFS locale | Cerca fermate (`kind="stops"`) o linee (`kind="routes"`) in uno dei 10 feed GTFS statici scaricati *on-demand* restituendo `"source"`, `"count"`, `"total_matched"` e `min_date`/`max_date` in ISO `YYYY-MM-DD` (`feed_id`, `kind="stops"\|"routes"`, `query` (`str \| int \| None`), `limit=20`, max `100`, `refresh=False`; `lat`, `lon` e `radius_km=None` con `> 0` e `<= 500` — default effettivo `1.0` km con `lat`/`lon` — si applicano esclusivamente a `kind="stops"` e vengono rifiutati senza `lat`/`lon` o con `kind="routes"`). |
| 15 | `gtfs_stop_ephemeris` | Motore GTFS locale | Calcola le partenze esatte (efemeridi/calendario) a una fermata risolta per `stop_id`, `stop_code` o nome (con espansione `parent_station`), ancoraggio DST GTFS e finestre a cavallo della mezzanotte, restituendo `"source"`, `"count"`, `"total_matched"` e `date`/`min_date`/`max_date` in ISO `YYYY-MM-DD`. Parametri: `feed_id`, `stop` (`str \| int`), `date` (`YYYY-MM-DD`, `DD/MM/YYYY` o `YYYYMMDD`), `start_time`, `end_time`, `route_short_name` (`str \| int \| None`, matcha sia `route_short_name` che `route_id`, es. `"M1"` o `90` su ATM Milano), `include_arrivals=False` (di default esclude arrivi a capolinea e fermate `pickup_type=1`), `limit=30` (max `200`), `refresh=False`. |

### Catalogo Feed GTFS Statici (`feed_id`)

| `feed_id` | Operatore / Copertura | Fonte | Richiede BusOne | Uso commerciale |
|---|---|---|---|---|
| `atm` | ATM Milano (Metro M1–M5, tram, bus) | Comune di Milano / AMAT (`dati.comune.milano.it`) | No | Sì (CC BY 4.0) |
| `trenord` | Trenord, TILO, FerrovieNord | Regione Lombardia (`dati.lombardia.it`) | No | Sì (CC BY 4.0) |
| `varesine` | Autolinee Varesine / CTPI / Castano Turismo | CTPI / Varesine (`ctpi.it` → `varesine.it`) | No | Sì (Pubblico) |
| `arriva` | Arriva Italia Lombardia (KM Cremona e SIA/SAIA Brescia; copertura minima Bergamo ~16 fermate, nessuna fermata Lecco nel feed BusOne `arriva`) | BusOne Proxy | Sì | Sì lato licenza upstream BusOne (con attribuzione); **caveat server**: `X-BusOne-Use: personal` è hardcoded e `TPL_LOMBARDIA_ENABLE_BUSONE=0` disabilita globalmente tutti i feed BusOne (inclusi `arriva` e `italo`) |
| `italo` | Italo NTV (Alta Velocità, `route_type=101`) | BusOne Proxy | Sì | Sì lato licenza upstream BusOne (con attribuzione); **caveat server**: `X-BusOne-Use: personal` è hardcoded e `TPL_LOMBARDIA_ENABLE_BUSONE=0` disabilita globalmente tutti i feed BusOne (inclusi `arriva` e `italo`) |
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
| **MI / MB / LO / PV** | **STAR Mobility** (Lodi, Milano, Pavia) | ✅ Completo | ✅ Via BusOne (`starmobility`) | ✅ Via BusOne GTFS-RT (`starmobility`) | 🟡 Parziale (avvisi Muoversi) | Il link Nextcloud ufficiale su `usbshare.agenziatpl.it` restituisce **HTTP 503 Service Unavailable** (oltre a token instabili ad ogni aggiornamento). Il feed BusOne richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1` ed è limitato ad uso personale/non commerciale/no-profit. |
| **MI / MB / LO / PV** | **Movibus, NET (Nord Est Trasporti), STAV, AirPullman, STIE** | ✅ Completo (fermate, orari, routing) | ❌ Assente | ❌ Assente | 🟡 Parziale (avvisi Muoversi) | I download GTFS su `usbshare.agenziatpl.it` rispondono **HTTP 503** con token instabili; STIE è indicata come non disponibile su `agenziatpl.it`. Movibus, NET, STAV (parziale) e STIE esistono solo come XML **NeTEx Livello 1** su CCISS NAP; **AirPullman** è assente sia da CCISS NAP che da BusOne. |
| **Bergamo** | **ATB Bergamo & TEB Tram T1** (incl. Funicolari Città Alta e San Vigilio) | ✅ Completo (fermate, orari, routing) | ❌ Assente | ❌ Assente | 🟡 Parziale (avvisi Muoversi) | Il sito `atb.bergamo.it` è protetto da challenge anti-bot **Barracuda** (`barracuda.js`); l'API ufficiale *Orari partenze ATB 2.0* è dietro registrazione **E015**. Gli orari statici esistono solo in formato **NeTEx Livello 1** su CCISS NAP. |
| **Bergamo** | **Arriva Italia / SAB** (Bergamo Trasporti Est/Ovest/Sud) | ✅ Completo | 🟡 Parziale (copertura minima via BusOne `arriva`: prevalentemente Cremona e Brescia con solo ~16 fermate su Bergamo; upstream commerciale OK con attribuzione, server hardcoda `X-BusOne-Use: personal`) | 🟡 Parziale via BusOne GTFS-RT (`arriva`: GPS live prevalentemente Brescia/Garda/Cremona, copertura minima su Bergamo SAB) | 🟡 Parziale (avvisi Muoversi) | Richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1` per GTFS/GTFS-RT (`TPL_LOMBARDIA_ENABLE_BUSONE=0` disabilita globalmente tutti i feed BusOne, inclusi `arriva` e `italo`; il server hardcoda `X-BusOne-Use: personal`). Il feed BusOne `arriva` copre prevalentemente Cremona e Brescia con copertura minima su Bergamo (~16 fermate); gli orari completi Bergamo SAB e i partner consortili (es. TBSO/Locatelli) pubblicano solo NeTEx Livello 1 su CCISS NAP (usare Muoversi in Lombardia per gli orari completi su Bergamo). |
| **Brescia** | **Brescia Trasporti / Brescia Mobilità** (Metro + Bus) | ✅ Completo | ✅ Via BusOne (`brescia`) | ✅ Via BusOne GTFS-RT (`brescia`) | 🟡 Parziale (avvisi Muoversi) | L'accesso diretto a `www.bresciamobilita.it` è bloccato da **Akamai EdgeSuite WAF (HTTP 403)**. BusOne fornisce GTFS e GTFS-RT funzionanti con `TPL_LOMBARDIA_ENABLE_BUSONE=1` (uso personale/non commerciale/no-profit). |
| **Brescia** | **Arriva Italia / SIA-SAIA** (Trasporti Brescia Nord/Sud) | ✅ Completo | ✅ Via BusOne (`arriva`; upstream commerciale OK con attribuzione, server hardcoda `X-BusOne-Use: personal`) | ✅ Via BusOne GTFS-RT (`arriva`: GPS live prevalentemente Brescia/Garda/Cremona, copertura minima su Bergamo SAB) | 🟡 Parziale (avvisi Muoversi) | Richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1` (`TPL_LOMBARDIA_ENABLE_BUSONE=0` disabilita globalmente tutti i feed BusOne, inclusi `arriva` e `italo`; il server hardcoda `X-BusOne-Use: personal`). Gli orari Trasporti Brescia Nord/Sud sono presenti anche come NeTEx Livello 1 su CCISS NAP. |
| **Como / Lecco / Varese** | **ASF Autolinee** (Como) | ✅ Completo | ✅ Via BusOne (`asf`) | ✅ Via BusOne GTFS-RT (`asf`) | 🟡 Parziale (avvisi Muoversi) | Lo ZIP GTFS ufficiale sul portale dell'Agenzia CLV (`tplcomoleccovarese.it`) è fermo all'orario invernale 2025–2026 (scaduto). Il feed aggiornato via BusOne richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1` ed è per uso personale/non commerciale/no-profit. |
| **Como / Lecco / Varese** | **Autolinee Varesine / CTPI & Castano Turismo** (Varese) | ✅ Completo | ✅ Ufficiale (`varesine`, `ctpi.it` → `varesine.it`) | ❌ Assente | 🟡 Parziale (avvisi Muoversi) | Nessuna API pubblica in tempo reale esposta dall'operatore. |
| **Como / Lecco / Varese** | **Linee Lecco, Arriva Lecco / Addabus, FNMA, AMSC (Gallarate), SACO** | ✅ Completo (fermate, orari, routing) | ❌ Assente (il feed BusOne `arriva` non contiene fermate su Lecco — copre Cremona e Brescia con minima copertura Bergamo ~16 fermate; gli ZIP CLV sono scaduti) | ❌ Assente (il feed BusOne `arriva` non copre Lecco; nessun feed pubblico per Linee Lecco, Arriva Lecco, FNMA, AMSC e SACO) | 🟡 Parziale (avvisi Muoversi) | Il feed BusOne `arriva` GTFS/GTFS-RT copre prevalentemente Cremona e Brescia con copertura minima su Bergamo (~16 fermate) e nessuna fermata su Lecco. Tutti gli 8 ZIP GTFS pubblicati dall'Agenzia CLV (`tplcomoleccovarese.it`) sono **scaduti** (invernale 2025–2026, date fine gennaio–agosto 2026). Orari aggiornati disponibili solo come **NeTEx Livello 1** su CCISS NAP; usare Muoversi in Lombardia per fermate, orari e routing su Lecco. |
| **Cremona / Mantova** | **APAM Mantova** | ✅ Completo (fermate, orari, routing) | ❌ Assente | ✅ Nativo (`get_apam_realtime`: fermate e arrivi live) | 🟡 Parziale (avvisi Muoversi) | Nessun archivio GTFS ZIP pubblico: gli orari statici sono pubblicati solo come **NeTEx Livello 1** su CCISS NAP. |
| **Cremona / Mantova** | **Arriva Italia / KM Cremona & Autoguidovie** (Cremona, Crema) | ✅ Completo | ✅ Via BusOne (`arriva` + `autoguidovie`) | ✅ Via BusOne GTFS-RT (`arriva` GPS live prevalentemente Brescia/Garda/Cremona, copertura minima Bergamo SAB + `autoguidovie`) | ✅ Completo (RSS Autoguidovie Cremona/Crema + Muoversi) | Richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1` (`arriva` upstream commerciale OK con attribuzione ma server hardcoda `X-BusOne-Use: personal` e `TPL_LOMBARDIA_ENABLE_BUSONE=0` disabilita globalmente tutti i feed BusOne inclusi `arriva` e `italo`; `autoguidovie` solo personale/non commerciale). |
| **Sondrio** | **STPS Sondrio & Automobilistica Perego** | ✅ Completo (fermate, orari, routing) | ❌ Assente | ❌ Assente | 🟡 Parziale (avvisi Muoversi) | Nessun GTFS ZIP pubblico e nessuna API real-time; orari statici disponibili solo in formato **NeTEx Livello 1** su CCISS NAP. |
| **Ferroviario Regionale** | **Trenord, TILO & FerrovieNord** (S1–S13, RE, R, Malpensa Express, Brescia–Iseo–Edolo) | ✅ Completo (Muoversi + LeFrecce BFF con tariffe) | ✅ Ufficiale (`trenord`, CC BY 4.0, `dati.lombardia.it`) | ✅ Nativo (ViaggiaTreno tabelloni e stato treni RFI + FNM; 42 direttrici Trenord) | ✅ Completo (stato/severità/news direttrici Trenord + Muoversi) | Il feed GTFS-RT v2.0 di Trenord su **E015** richiede registrazione/JWT e `/mia/bff/train` usa payload cifrati AES (non decifrati). **ViaggiaTreno** copre nativamente i treni Trenord/FNM senza autenticazione, ma `viaggiatreno.it` può occasionalmente applicare rate-limiting o blocchi Akamai **HTTP 403** su IP cloud/automatizzati (in tal caso `search_rail_stations` degrada automaticamente a Trenord `/store-api/stations`, mentre `plan_rail_trip`, `get_trenord_direttrici` e `gtfs_stop_ephemeris("trenord")` continuano a funzionare). |
| **Ferroviario Nazionale** | **Trenitalia** (Frecciarossa, InterCity, EuroCity, Regionali) | ✅ Completo (LeFrecce BFF con tariffe + Muoversi) | ✅ Via BusOne (`trenitalia`, da CCISS NAP) | ✅ Nativo (ViaggiaTreno tabelloni e stato treni) | 🟡 Parziale (avvisi treno ViaggiaTreno + Muoversi) | Il GTFS statico via BusOne richiede `TPL_LOMBARDIA_ENABLE_BUSONE=1` (uso personale/non commerciale); `viaggiatreno.it` può occasionalmente rispondere **HTTP 403** (Akamai) su IP cloud/automatizzati (in tal caso `search_rail_stations` degrada automaticamente a Trenord `/store-api/stations` per le stazioni lombarde, mentre `plan_rail_trip` via LeFrecce — nativo anche senza BusOne — e `gtfs_stop_ephemeris("trenitalia")` con BusOne abilitato continuano a funzionare). |
| **Alta Velocità** | **Italo NTV** | ❌ Assente | ✅ Via BusOne (`italo`, `route_type=101`; upstream commerciale OK con attribuzione, server hardcoda `X-BusOne-Use: personal`) | ❌ Assente | ❌ Assente | Non integrato in RFI ViaggiaTreno né in LeFrecce/Muoversi; gli orari statici via BusOne (`italo`) richiedono `TPL_LOMBARDIA_ENABLE_BUSONE=1` (`TPL_LOMBARDIA_ENABLE_BUSONE=0` disabilita globalmente tutti i feed BusOne, inclusi `arriva` e `italo`; il server hardcoda `X-BusOne-Use: personal`). |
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
uv run pytest -v -W error::pytest.PytestDeprecationWarning

# Formattazione e controllo statico con Ruff
uv run ruff format --check src tests
uv run ruff check src tests
```
