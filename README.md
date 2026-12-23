# Polaris MT5 Cloud Book

Bridge read-only sempre attivo per il **Market Depth (DOM)** di Polaris.

Legge il book dal MetaTrader 5 Web Terminal pubblico con un conto **DEMO**
MetaQuotes-Demo e pubblica gli snapshot nella tabella Supabase
`public.market_book_snapshots` di Polaris tramite la RPC `market_book_ingest`.
Non richiede Windows, non richiede il PC dell'utente e non avvia nessun
terminale locale. Nessun ordine viene inviato o modificato.

## Come funziona

- Workflow `Polaris MT5 Cloud Book` (`book.yml`): parte ogni 4 ore e resta
  attivo ~5h45 (limite job GitHub 6h). Le sessioni si sovrappongono ~1h45,
  quindi il book resta aggiornato anche con piccoli ritardi di schedulazione.
  Il workflow termina prima del limite GitHub e riconnette automaticamente in
  caso di caduta della connessione.
- `keepalive.yml`: un commit al mese evita che GitHub disattivi i workflow
  schedulati dopo 60 giorni di inattività del repository.
- Il codice del bridge è una copia operativa di
  `scripts/aegis_mt5_cloud_bridge.py` del repository privato Polaris
  (sincronizzato manualmente). I test unitari sono in
  `scripts/aegis_mt5_cloud_bridge_test.py`.
- Il formato del book è quello del Web Terminal build 6416 (snapshot + delta);
  è presente un fallback di lettura per il formato precedente. Se MetaQuotes
  cambia protocollo il workflow fallisce in modo visibile e il book di Polaris
  mostra lo stato onesto `STALE`/`NON DISPONIBILE` senza inventare livelli.

## Configurazione (GitHub Actions Secrets)

Impostare in **Settings → Secrets and variables → Actions**:

| Secret | Significato |
| --- | --- |
| `SUPABASE_URL` | URL progetto Supabase Polaris |
| `SUPABASE_ANON_KEY` | Anon key pubblica Supabase |
| `AEGIS_MT5_BRIDGE_TOKEN` | Token dedicato del bridge (hash in `bridge_tokens`) |
| `PYMT5_LOGIN` | Login del conto DEMO MetaQuotes-Demo |
| `PYMT5_PASSWORD` | Password del conto DEMO MetaQuotes-Demo |

Nessun segreto è salvato nel repository o nei log. Il conto è un conto demo
creato dal Web Terminal MetaQuotes; non usare credenziali di conti reali.

## Esecuzione manuale

```bash
gh workflow run book.yml -R <owner>/polaris-mt5-cloud -f duration_seconds=120
```

In locale (per test) servono le stesse variabili d'ambiente più
`PYMT5_LOGIN`/`PYMT5_PASSWORD`, poi:

```bash
python scripts/aegis_mt5_cloud_bridge_test.py
python scripts/aegis_mt5_cloud_bridge.py
```

Variabili opzionali: `MT5_CLOUD_MAX_SECONDS`, `MT5_CLOUD_BOOK_SYMBOLS`,
`MT5_CLOUD_SYMBOL_MAP`, `MT5_CLOUD_BOOK_INTERVAL_MS`, `MT5_CLOUD_BOOK_DEPTH`,
`MT5_CLOUD_SERVER_UTC_OFFSET_MINUTES`.

## Limiti

- È un client non ufficiale del Web Terminal (`mt5-web-client`): va trattato
  come sorgente descrittiva read-only, non come feed di esecuzione ordini.
- Il broker MetaQuotes-Demo può cambiare build/protocollo o limitare le
  sessioni; il workflow è pubblico proprio per usare i runner Linux gratuiti
  di GitHub Actions e resta indipendente dal PC dell'utente.
- Polaris continua a mostrare `STALE` se l'ultimo snapshot ha più di 15 secondi
  e `NON DISPONIBILE` se non esiste alcun book per il simbolo.
