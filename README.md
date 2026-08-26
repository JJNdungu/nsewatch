# nsewatch

Terminal share price monitor for the Nairobi Securities Exchange and anywhere else.
Python 3.9+, standard library only — nothing to `pip install`.

```bash
chmod +x nsewatch.py
./nsewatch.py add SCOM --name "Safaricom Plc" --low 30 --high 40
./nsewatch.py add EQTY --name "Equity Group Holdings" --low 80 --high 95
./nsewatch.py update
```

## Commands

| | |
|---|---|
| `add SYMBOL [--name] [--market] [--low] [--high]` | watch a ticker, with optional alert band |
| `remove SYMBOL` | drop it and its history |
| `list` | watchlist with last price, sparkline and warnings |
| `update` | one reading from every configured source |
| `watch --interval 300 [--market-hours]` | update on a loop |
| `app [--interval 300] [--market-hours]` | open the window, starting the service if needed |
| `service [--interval 300] [--market-hours]` | collect prices with no window |
| `status` | is the background service running |
| `stop` | stop the background service |
| `serve [--port 8765] [--host 127.0.0.1]` | the same watchlist in a browser |
| `symbols [--refresh]` | NSE-listed companies used for autocomplete |
| `log SYMBOL PRICE` | record a price by hand |
| `import prices.csv [--symbol X] [--add-missing]` | load historical prices from a file |
| `export prices.csv` | every reading ever taken |
| `config [--key value]` | show or set sources |

## As a desktop app

```bash
./nsewatch.py app
```

Opens in its own window: no address bar, no tabs, its own taskbar entry. The window
is only a view — **closing it leaves prices being collected**. Run it again and it
reattaches to the service already running rather than starting a second one; `stop`
is what actually ends it, and `status` says whether anything is running. It is still the web interface underneath, but there is nothing to
install for it — it borrows a Chromium-family browser (Chrome, Chromium or Edge) in
`--app` mode. The port is whatever the OS hands out, so two copies never collide, and
the window keeps its size and position between runs.

`--interval` takes a reading on a timer for as long as the window is open (300s by
default, `0` to disable), and `--market-hours` skips the passes outside 09:30–15:00 EAT
on weekdays. The header says which of those is happening — `updating every 5m · market
hours only · last 14:05` — so a quiet app is never ambiguous between working and stuck.
A manual **Update now** and a scheduled pass can never overlap.

On Windows, `nsewatch.lnk` next to the script launches it with no console window, and a
copy in the Start Menu does the same. Because there is no console in that mode, a
failure that would otherwise print — no browser installed, port unavailable — is shown
in a dialog instead of vanishing.

### Always on

`app` splits in two: a `service` that holds the database, serves the page and polls on
a timer, and a window that is only a view onto it. The service records its port in
`~/.local/share/nsewatch/runtime.json`, so a second `app` finds it and reattaches
instead of racing it for the database.

On Windows a shortcut in the Startup folder (`nsewatch service.lnk`) starts the
service at login, so collection continues whether or not anyone opens the window.
Delete that shortcut to stop it starting; `nsewatch.py stop` ends the running one.

```bash
./nsewatch.py status       # running? on which port? when did it last update?
./nsewatch.py stop         # end it
./nsewatch.py app --stop-on-close   # the old behaviour, window owns the service
```

## In a browser

```bash
./nsewatch.py serve
```

Serves the watchlist on http://127.0.0.1:8765 — same database, same cross-check, no
extra dependencies. Price cards carry the alert lamp and the warning flags; clicking
one opens the full history as a line per source, so a disagreement is visible as two
lines pulling apart rather than a number in a table. Hand-logged readings are drawn as
diamonds, not joined into a line — two prices entered a fortnight apart are not a trend.
There is a readings table behind a toggle, and `?theme=dark` pins the theme.

Add, remove, log a price, edit the alert band, trigger an update and edit the source
configuration all work from the page. `#SCOM` links straight to a ticker.

Typing in the symbol box matches the NSE's own list of listed companies by either
symbol or company name — `bank` offers the five banks, `saf` offers SCOM — and picking
one fills in the symbol, name and market. The list comes from
<https://www.nse.co.ke/listed-companies/>, is cached in
`~/.local/share/nsewatch/nse_symbols.json` and re-read when it is more than a week old,
so autocomplete keeps working offline. `nsewatch.py symbols --refresh` re-reads it now,
and `NSEWATCH_SYMBOLS` moves the cache. If the NSE is unreachable and nothing is cached,
the box falls back to suggesting tickers already on your watchlist and says so.

It binds to 127.0.0.1, so only this machine can reach it. There is no login: bind it
somewhere else only if you accept that anyone who can open the page can rewrite the
watchlist and store new API keys. Keys already set are masked on the way out and are
never sent to the browser; a key held in an environment variable is shown as read-only,
because the file cannot override it.

## Loading history

```bash
./nsewatch.py import SCOM.csv --symbol SCOM --source history
```

Prices only accumulate from the moment you start watching, so a new watchlist has
nothing to plot. `import` fills that in from any delimited file. Column names are
matched the same forgiving way as a live feed — `Ticker`, `symbol` and `code` all
name a ticker; `Closing Price`, `price`, `adj close` and `price_kes` all name a
price — and `--symbol` covers files that identify the ticker by filename instead of
a column. Dates are read in ISO, `YYYYMMDD`, `DD/MM/YYYY` and a few other spellings.
A header delimited differently from its own data rows is handled too, which sounds
absurd until you meet one.

Imported readings get their own source name, so they are drawn as a separate,
recessive line rather than confused with live quotes, and re-importing the same
file changes nothing. Readings far apart in time are never cross-checked against
each other: a 2022 close and today's quote are not two sources disagreeing.

## Building a Windows executable

The app needs nothing installed to *run* from source. To hand someone a single
double-clickable file instead, PyInstaller will bundle the interpreter with it —
a build-time dependency only; the resulting executable needs no Python.

```bash
pip install pyinstaller
python -c "import nsewatch,pathlib; pathlib.Path('nsewatch.ico').write_bytes(nsewatch.ico_bytes())"
python -m PyInstaller --name nsewatch --onefile --noconsole --icon nsewatch.ico nsewatch.py
```

The executable appears in `dist/`. Run with no arguments it opens the window;
every command works the same as the script (`nsewatch.exe status`, `nsewatch.exe
list`). It is deliberately not committed: it is a build artefact, it is large,
and it goes stale the moment the source changes.

To keep it collecting prices whether or not a window is open, register a
scheduled task that starts it at logon and re-checks every few minutes, ignoring
the start if it is already running. Windows' own *restart on failure* setting
does not cover a killed process — a repeating trigger does.

## Sources

Every configured source is queried on each pass and the results are compared. A
disagreement over 3% is flagged; a quote older than 7 days is flagged; a reading
with no date is flagged as undated. That cross-check is the point of running more
than one.

```bash
# Apify actor — reads whatever its last successful run produced
./nsewatch.py config --apify-actor username~actor-name --apify-token apify_api_...

# Apify dataset — one fixed run, read-only GET, no token needed
./nsewatch.py config --apify-dataset-url https://api.apify.com/v2/datasets/YOUR_ID/items

# RapidAPI — key stays on this machine
export RAPIDAPI_KEY=...
./nsewatch.py config --rapidapi-url 'https://HOST/quote?symbol={symbol}' \
                     --rapidapi-host HOST

# Web-search lookup via the Anthropic API (needs your own key)
export ANTHROPIC_API_KEY=sk-ant-...
```

Prefer the actor to the dataset. A dataset id is one frozen run, so a watchlist
pointed at one re-reads the same prices for ever; the actor form reads the newest
successful run each pass. Rows are matched on `symbol`, `ticker` or `code` and priced
from `price`, `last`, `lastPrice`, `close`, `closing`, `currentPrice` or `dayPrice`, and
an actor that returns named lists (gainers, losers, most-traded) rather than one flat
array is read the same way. Note that an actor covering only gainers and losers will
quote a ticker on the days it moves and stay silent otherwise — that shows up as
`no price from any source`, not as an error.

`{symbol}` is substituted per ticker. Leave `--rapidapi-price-path` unset and the
response is searched for the first plausible price field; set it (e.g.
`body.primaryData.lastSalePrice`) when auto-detection picks the wrong number.

Environment variables always override the config file, so secrets need never be
written to disk. When the file is written it is restricted to the current user —
mode 600 on Unix, and an explicit ACL on Windows, where `chmod` cannot express that.
Whichever happened is printed when you save, rather than assumed: a `config` command
that cannot lock the file down says so instead of claiming it did.

Data lives in `~/.local/share/nsewatch/prices.db` (SQLite — query it directly if
you want), config in `~/.config/nsewatch/config.json`. Both paths can be moved
with `NSEWATCH_DB` and `NSEWATCH_CONFIG`.

## Running it unattended

`--market-hours` skips every pass outside 09:30–15:00 EAT on weekdays, which
removes about 80% of the calls without losing anything — nothing trades then.
Three consecutive rounds that return nothing stop the loop rather than hammering
a broken source.

For a machine that should keep watching across reboots, install the systemd unit:

```bash
mkdir -p ~/.config/systemd/user
cp nsewatch.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now nsewatch
journalctl --user -u nsewatch -f
```

Edit the `ExecStart` path and interval first, and put secrets in
`~/.config/nsewatch/env` (mode 600) rather than in the unit file.

## What this does not do

Prices come from public sources on a delay, and for thinly traded NSE counters
they can be days old — the flags tell you when. Treat it as a monitor, not a
trading feed, and confirm against your broker or the exchange before acting on a
number. If you need data you can rely on contractually, the NSE licenses delayed,
end-of-day and historical feeds through their data services.
