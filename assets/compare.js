// Benchmarks for the title page: how a programme compares with the other programmes on the same
// list. A list is one day's Total TV or Online list (14 or 90 days) in one demo: the 20 most
// watched programmes of each of the three groups, 60 in all. The yardstick is the list's median,
// and the usual range is the middle half of the list (lower to upper quartile). A few hits (news,
// a final) lift the average far above a typical programme, so the median is the fairer measure;
// the average is still in each strip's tooltip.

// ---------------------------------------------------------------- statistics

// Quantile of an ascending array, interpolated as Excel's QUARTILE.INC does
function quantile(sorted, q) {
    if (!sorted.length) return null;
    const position = (sorted.length - 1) * q;
    const low = Math.floor(position);
    const high = Math.ceil(position);
    return sorted[low] + (sorted[high] - sorted[low]) * (position - low);
}

function distribution(values) {
    const sorted = values.filter(Number.isFinite).sort((a, b) => a - b);
    if (!sorted.length) return null;
    return {
        n: sorted.length,
        median: quantile(sorted, 0.5),
        q1: quantile(sorted, 0.25),
        q3: quantile(sorted, 0.75),
        mean: sorted.reduce((sum, value) => sum + value, 0) / sorted.length,
        max: sorted[sorted.length - 1],
    };
}

// Finnpanel's figures are whole thousands; a median of two or an average is shown the same way
function viewersText(value) {
    return fullNumber(Math.round(value / 1000) * 1000);
}

// "2,1 ×" (of the median)
function ratioText(value, median) {
    const ratio = value / median;
    return `${decimal(ratio, ratio >= 10 ? 0 : 1)}${NBSP}×`;
}

// "+15 %-yks.": the difference of two shares in percentage points
function pointsText(difference) {
    const points = Math.round(difference * 100);
    return `${points > 0 ? '+' : points < 0 ? '−' : '±'}${Math.abs(points)}${NBSP}%-yks.`;
}

// ---------------------------------------------------------------- lists

// history.lists[source][period]: list date -> that day's rows, every demo. Built once per visit.
function listsOf(history, source, period) {
    if (!history.lists) {
        const lists = {totaltv: {}, online: {}};
        const add = (name, row) => {
            const byDate = lists[name][row.Period] || (lists[name][row.Period] = new Map());
            if (!byDate.has(row.Date)) byDate.set(row.Date, []);
            byDate.get(row.Date).push(row);
        };
        history.totaltv.forEach(row => add('totaltv', row));
        history.online.forEach(row => add('online', row));
        history.lists = lists;
    }
    return history.lists[source][period] || new Map();
}

// scope: 'all' (the whole list) or a group key (that group's own 20)
function inScope(service, scope) {
    return scope === 'all' || groupKeyOf(service) === scope;
}

function cached(history, id, build) {
    if (!history.benchmarks) history.benchmarks = new Map();
    if (!history.benchmarks.has(id)) history.benchmarks.set(id, build());
    return history.benchmarks.get(id);
}

// The programmes of one list in one demo: one entry per programme and group (a Ruutu series can
// be on a list with several episodes; the best one counts), largest first
function listProgrammes(rows, demo, scope) {
    const best = new Map();
    rows.forEach(row => {
        if (row.Demo !== demo || !inScope(row.Service, scope)) return;
        const key = titleKey(row.Program);
        const id = `${groupKeyOf(row.Service)}|${key}`;
        const value = Number(row.Viewers);
        const current = best.get(id);
        if (!current || value > current.value) {
            best.set(id, {key, name: seriesName(row.Program), service: row.Service, value});
        }
    });
    return [...best.values()].sort((a, b) => b.value - a.value);
}

// The median and middle half of every list of one source, period and demo, oldest first. `end`
// is the window's last day, where the title page plots list figures.
function listMedians(history, source, period, demo, scope) {
    return cached(history, `median|${source}|${period}|${demo}|${scope}`, () => {
        const result = [];
        listsOf(history, source, period).forEach((rows, date) => {
            const stats = distribution(listProgrammes(rows, demo, scope).map(entry => entry.value));
            if (stats && stats.n >= 3) result.push({date, end: rowWindow(rows[0]).end, ...stats});
        });
        return result.sort((a, b) => a.date.localeCompare(b.date));
    });
}

// Kohderyhmät's comparison (lists.js) of one list: every programme with its figure in each demo,
// its under-45 share and the list floors
function listComparison(history, source, period, date) {
    return cached(history, `comparison|${source}|${period}|${date}`, () =>
        buildComparison(listsOf(history, source, period).get(date) || []));
}

// The programme's entry in a comparison; its biggest if it is on the list for two groups
function ownShow(shows, key) {
    return shows.filter(show => titleKey(show.program) === key)
        .sort((a, b) => (b.values['3+'] || 0) - (a.values['3+'] || 0))[0] || null;
}

function splitShows(shows, scope) {
    return shows.filter(show => show.split !== null && inScope(show.service, scope));
}

// The median and middle half of the under-45 share on every list that has the age groups
function listSplits(history, source, period, scope) {
    return cached(history, `split|${source}|${period}|${scope}`, () => {
        const result = [];
        listsOf(history, source, period).forEach((rows, date) => {
            if (!rows.some(row => row.Demo === 'Alle 45')) return;
            const stats = distribution(splitShows(listComparison(history, source, period, date), scope).map(show => show.split));
            if (stats && stats.n >= 3) result.push({date, end: rowWindow(rows[0]).end, ...stats});
        });
        return result.sort((a, b) => a.date.localeCompare(b.date));
    });
}

// Each programme of a Total TV list with its online share: its figure on the Online 14-day list of
// the same day (the same 14 days) over its Total TV figure, as on the Kärkilista (toplist.js).
// null when there is no Online list that day.
function listOnlineShares(history, date, demo) {
    return cached(history, `online|${date}|${demo}`, () => {
        const onlineRows = listsOf(history, 'online', '14D').get(date) || [];
        if (!onlineRows.length) return null;
        const rows = (listsOf(history, 'totaltv', '14D').get(date) || [])
            .filter(row => row.Demo === demo).map(row => ({...row}));
        enrichTotalTv(rows, onlineRows, []);
        const best = new Map();
        rows.forEach(row => {
            const id = `${groupKeyOf(row.Service)}|${titleKey(row.Program)}`;
            const current = best.get(id);
            if (!current || Number(row.Viewers) > Number(current.Viewers)) best.set(id, row);
        });
        return [...best.values()];
    });
}

// Under-45s as a share of the whole population, from Finnpanel's population figures on the list
function populationShare(rows) {
    const population = demo => Number((rows.find(row => row.Demo === demo) || {}).Population);
    const share = population('Alle 45') / population('3+');
    return Number.isFinite(share) && share > 0 && share < 1 ? share : null;
}

// ---------------------------------------------------------------- the programme against a list, in words

function sizeVerdict(value, stats) {
    if (value > stats.q3) return 'kuuluu listan suurimpaan neljännekseen';
    if (value >= stats.q1) return 'sijoittuu listan keskivaiheille';
    return 'kuuluu listan pienimpään neljännekseen';
}

function ageVerdict(share, stats) {
    if (Math.abs(share - stats.median) <= 0.02) return 'Yleisön ikärakenne on listan tavallista tasoa';
    if (share > stats.q3) return 'Yleisö on selvästi nuorempi kuin listan ohjelmilla tavallisesti';
    if (share > stats.median) return 'Yleisö on hieman nuorempi kuin listan ohjelmilla tavallisesti';
    if (share >= stats.q1) return 'Yleisö on hieman vanhempi kuin listan ohjelmilla tavallisesti';
    return 'Yleisö on selvästi vanhempi kuin listan ohjelmilla tavallisesti';
}

// ---------------------------------------------------------------- the comparison card

const STRIP_LABELS = {'3+': 'Kaikki 3+', 'Alle 45': 'Alle 45-vuotiaat', '45+': '45 vuotta täyttäneet', '25-64': '25–64-vuotiaat'};

/**
 * The card that sets the programme against the rest of one list: one strip per demo, then the
 * under-45 share and (Total TV) the online share. Returns {section, draws} or null when the
 * programme has never been on a Total TV or Online list. draws render the strips once the card is
 * in the page (they need its width) and again on resize.
 * context: {scope ('all' or a group key), scopeName ('Yle'), redraw}
 */
function renderCompareCard(title, history, context) {
    const {scope, redraw} = context;
    const windowLabel = titleState.window === '14D' ? '14 päivää' : '90 päivää';
    const onlineRows = title.online.filter(row => row.Period === titleState.window);
    const sources = [
        ['totaltv', 'Total TV', title.totaltv.length ? null : 'Ohjelma ei ole ollut Total TV -listalla'],
        ['online', `Online, ${windowLabel}`, onlineRows.length ? null : `Ohjelma ei ole ollut Online-listalla (${windowLabel})`],
    ];
    const available = sources.filter(([, , disabled]) => !disabled).map(([value]) => value);
    if (!available.length) return null;
    if (!available.includes(titleState.cmpSource)) titleState.cmpSource = available[0];
    const source = titleState.cmpSource;
    const period = source === 'totaltv' ? '14D' : titleState.window;
    // The lists the programme is on in the chosen demo (as the headline figure); any demo if none
    const ownRows = source === 'totaltv' ? title.totaltv : onlineRows;
    const datesOf = rows => [...new Set(rows.map(row => row.Date))].sort();
    const demoDates = datesOf(ownRows.filter(row => row.Demo === titleState.demo));
    const dates = demoDates.length ? demoDates : datesOf(ownRows);
    const date = dates.includes(titleState.cmpDate) ? titleState.cmpDate : dates[dates.length - 1];
    const listRows = listsOf(history, source, period).get(date) || [];
    const window = rowWindow(listRows[0]);
    const shows = listComparison(history, source, period, date);
    const own = ownShow(shows, title.key);
    const sourceName = source === 'totaltv' ? 'Total TV' : `Online, ${windowLabel}`;
    const listName = scope === 'all' ? 'koko lista' : `vain ${genitive(context.scopeName)} lista`;

    const section = card('Verrattuna listan muihin ohjelmiin',
        `${sourceName}: lista ${finnishDate(date)}, ajanjakso ${windowText(window.start, window.end)} · ${listName}.`);
    section.classList.add('compare-card');
    const tools = el('div', 'compare-tools');
    tools.appendChild(segmented(sources, source, value => { titleState.cmpSource = value; titleState.cmpDate = null; redraw(); }, 'Lista'));
    tools.appendChild(dateStepper(dates, date, value => { titleState.cmpDate = value; redraw(); }));
    section.querySelector('.card-head').appendChild(tools);

    // ---- one row per strip
    const rows = [];
    const sourceColor = SOURCE_COLORS[source];
    const rowColor = {'3+': sourceColor, 'Alle 45': AGE_COLORS['Alle 45'], '45+': AGE_COLORS['45+'], '25-64': sourceColor};
    DEMO_ORDER.forEach(demo => {
        const entries = listProgrammes(listRows, demo, scope);
        if (entries.length < 3) return;
        const stats = distribution(entries.map(entry => entry.value));
        const value = own ? own.values[demo] : null;
        const onList = Boolean(own && own.demos[demo]);
        const ceiling = own ? own.ceilings[demo] : null;
        const row = {
            id: demo, label: STRIP_LABELS[demo], sub: 'katsojia', color: rowColor[demo], stats,
            entries: entries.filter(entry => entry.key !== title.key),
            own: {value, approx: value !== null && !onList, ceiling: value === null ? ceiling : null},
            max: Math.max(stats.max, value || 0, ceiling || 0),
            format: viewersText, axisFormat: compact, kind: 'viewers',
        };
        if (value !== null) {
            row.valueText = `${row.own.approx ? '≈' : ''}${fullNumber(value)}`;
            row.compareText = `${ratioText(value, stats.median)} mediaani (${compact(stats.median)})`;
            row.rankText = onList ? `sija ${1 + entries.filter(entry => entry.value > value).length}/${entries.length}`
                : `ei ryhmän listalla, laskettu: ${own.derived[demo]}`;
        } else {
            row.valueText = 'ei listalla';
            row.compareText = ceiling ? `enintään ${fullNumber(ceiling)}` : 'luku ei tiedossa';
            row.rankText = ceiling ? `eli enintään ${ratioText(ceiling, stats.median)} mediaani` : '';
        }
        rows.push(row);
    });

    const ages = splitShows(shows, scope);
    let ageStats = null;
    if (ages.length >= 3) {
        ageStats = distribution(ages.map(show => show.split));
        const value = own ? own.split : null;
        const population = populationShare(listRows);
        const row = {
            id: 'split', label: 'Alle 45 -osuus', sub: 'katsojista alle 45-vuotiaita', color: AGE_COLORS['Alle 45'],
            stats: ageStats, max: 1, format: percent, axisFormat: percent, kind: 'share', heading: 'Yleisön rakenne',
            entries: ages.filter(show => titleKey(show.program) !== title.key)
                .map(show => ({key: titleKey(show.program), name: show.name, service: show.service, value: show.split, approx: show.splitApprox})),
            own: {value, approx: Boolean(own && own.splitApprox), ceiling: null},
            marker: population ? {value: population, label: `väestö ${percent(population)}`,
                tip: `Alle 45-vuotiaiden osuus koko väestöstä: ${percent(population)}`} : null,
        };
        if (value !== null) {
            row.valueText = `${row.own.approx ? '≈' : ''}${percent(value)}`;
            row.compareText = `${pointsText(value - ageStats.median)} mediaanista (${percent(ageStats.median)})`;
            row.rankText = `${1 + ages.filter(show => show.split > value).length}. nuorin ${ages.length} ohjelmasta`;
        } else {
            row.valueText = 'ei tiedossa';
            row.compareText = 'ohjelma ei ole ikäryhmien listoilla';
            row.rankText = '';
        }
        rows.push(row);
    }

    if (source === 'totaltv') {
        const demo = titleState.demo;
        const shares = listOnlineShares(history, date, demo);
        const listed = shares ? shares.filter(item => item.onlineShare !== null && inScope(item.Service, scope)) : [];
        if (listed.length >= 3) {
            const stats = distribution(listed.map(item => item.onlineShare));
            const ownRow = shares.filter(item => titleKey(item.Program) === title.key)
                .sort((a, b) => Number(b.Viewers) - Number(a.Viewers))[0];
            const value = ownRow ? ownRow.onlineShare : null;
            const ceiling = ownRow && value === null && ownRow.onlineCeiling ? Math.min(ownRow.onlineCeiling / Number(ownRow.Viewers), 1) : null;
            const row = {
                id: 'online', label: 'Online-osuus', sub: `katsojista verkossa (${DEMO_SHORT[demo]})`, color: SOURCE_COLORS.online,
                stats, max: 1, format: percent, axisFormat: percent, kind: 'share',
                entries: listed.filter(item => titleKey(item.Program) !== title.key)
                    .map(item => ({key: titleKey(item.Program), name: seriesName(item.Program), service: item.Service, value: item.onlineShare, approx: item.onlineShareApprox})),
                own: {value, approx: Boolean(ownRow && ownRow.onlineShareApprox), ceiling},
            };
            if (value !== null) {
                row.valueText = `${row.own.approx ? '≈' : ''}${percent(value)}`;
                row.compareText = `${pointsText(value - stats.median)} mediaanista (${percent(stats.median)})`;
                row.rankText = `${listed.length} ohjelmaa molemmilla listoilla`;
            } else if (ownRow) {
                row.valueText = 'ei Online-listalla';
                row.compareText = ceiling !== null ? `enintään ${percent(ceiling)}` : '';
                row.rankText = `${listed.length} ohjelmaa molemmilla listoilla`;
            } else {
                row.valueText = 'ei tiedossa';
                row.compareText = `ohjelma ei ole kohderyhmän ${DEMO_SHORT[demo]} listalla`;
                row.rankText = '';
            }
            rows.push(row);
        }
    }

    // ---- the lead: the comparison in words, the handle the strips back up
    const lead = el('p', 'compare-lead');
    const sizeRow = rows.find(row => row.id === titleState.demo && row.own.value !== null && !row.own.approx)
        || rows.find(row => row.kind === 'viewers' && row.own.value !== null && !row.own.approx);
    if (sizeRow) {
        lead.append(document.createTextNode(`${sizeRow.label}: ohjelma ${sizeVerdict(sizeRow.own.value, sizeRow.stats)}, `),
            el('strong', null, `${ratioText(sizeRow.own.value, sizeRow.stats.median)} mediaani`),
            document.createTextNode(` (${fullNumber(sizeRow.own.value)} katsojaa, mediaani ${viewersText(sizeRow.stats.median)}). `));
    }
    if (own && own.split !== null && ageStats) {
        lead.append(el('strong', null, ageVerdict(own.split, ageStats)),
            document.createTextNode(`: alle 45-vuotiaita ${own.splitApprox ? '≈' : ''}${percent(own.split)}, listan mediaani ${percent(ageStats.median)}.`));
    } else if (rows.length && !rows.some(row => row.id === 'split')) {
        lead.appendChild(document.createTextNode('Tältä päivältä on vain kaikkien katsojien (3+) lista; kohderyhmät kerätään 7.10.2026 alkaen.'));
    }
    if (lead.childNodes.length) section.appendChild(lead);

    // ---- the strips
    const legend = el('div', 'strip-legend');
    legend.setAttribute('aria-hidden', 'true');
    [['own', 'Tämä ohjelma'], ['tick', 'Listan muut ohjelmat'], ['median', 'Mediaani'], ['band', 'Keskimmäinen puolikas']]
        .forEach(([kind, text]) => {
            const item = el('span');
            item.append(el('i', `strip-key ${kind}`), document.createTextNode(text));
            legend.appendChild(item);
        });
    section.appendChild(legend);

    const list = el('ul', 'strips');
    const draws = [];
    rows.forEach(row => {
        if (row.heading) list.appendChild(el('li', 'strip-heading', row.heading));
        const item = el('li', `strip-row${row.id === titleState.demo ? ' is-selected' : ''}`);
        const label = el('div', 'strip-label');
        label.append(el('strong', null, row.label), el('small', null, row.sub));
        const plot = el('div', 'strip-plot');
        const values = el('div', 'strip-value');
        values.append(el('strong', row.own.value === null ? 'missing' : null, row.valueText),
            el('span', null, row.compareText), el('span', 'rank', row.rankText));
        item.append(label, plot, values);
        list.appendChild(item);
        draws.push(() => drawStrip(plot, row, title));
    });
    section.appendChild(list);

    const listParams = new URLSearchParams({view: 'table', date});
    if (period === '90D') listParams.set('period', '90D');
    if (titleState.demo !== '3+') listParams.set('demo', titleState.demo);
    if (scope !== 'all') listParams.set('service', scope);
    const foot = el('p', 'strip-foot');
    foot.append(document.createTextNode('Viivat ovat listan muita ohjelmia: vie hiiri viivan päälle nähdäksesi ohjelman ja klikkaa avataksesi sen sivun. '),
        link(`#/${source}?${listParams}`, 'Koko lista taulukkona →', 'detail-open'));
    section.appendChild(foot);

    const explain = el('details', 'explain');
    explain.appendChild(el('summary', null, 'Miten luen tätä?'));
    [
        'Vertailukohta on saman päivän lista: kunkin kanavan 20 katsotuinta ohjelmaa, yhteensä 60 (”Vertailu: vain …” rajaa yhden kanavan 20:een). Kukin ohjelma on mukana kerran, katsotuimmalla jaksollaan.',
        'Tumma pystyviiva on listan mediaani: puolet listan ohjelmista on sitä katsotumpia, puolet vähemmän katsottuja. Vaalea alue on listan keskimmäinen puolikas eli tavallinen taso. Mediaani kuvaa tavallista ohjelmaa paremmin kuin keskiarvo, jota muutama suosikki (uutiset, finaalit) nostaa; keskiarvo näkyy viivojen vihjeessä.',
        'Huomaa, että vertailussa ovat kärkilistan ohjelmat, eivät kaikki ohjelmat: jo listan mediaani on suosittu ohjelma.',
        'Alle 45 -osuus on alle 45-vuotiaiden osuus ohjelman katsojista: alle 45 ÷ (alle 45 + 45+). Se tunnetaan ohjelmille, joilla on luku kummastakin ikäryhmästä; ≈ tarkoittaa, että toinen luku on laskettu kaikista katsojista. Väestö-merkki on alle 45-vuotiaiden osuus koko väestöstä.',
        'Online-osuus on ohjelman Online-luku samoilta 14 päivältä jaettuna sen Total TV -luvulla. Vertailussa ovat ohjelmat, jotka ovat kummallakin listalla.',
    ].forEach(text => explain.appendChild(el('p', null, text)));
    section.appendChild(explain);
    return {section, draws};
}

// ‹ 7.12.2026 › through the lists the programme is on
function dateStepper(dates, date, onChange) {
    const wrap = el('div', 'date-stepper compact');
    wrap.setAttribute('role', 'group');
    wrap.setAttribute('aria-label', 'Listan päivä');
    const index = dates.indexOf(date);
    const step = (text, label, target) => {
        const button = el('button', 'step', text);
        button.type = 'button';
        button.setAttribute('aria-label', label);
        button.disabled = target < 0 || target >= dates.length;
        button.addEventListener('click', () => onChange(dates[target]));
        return button;
    };
    const shown = el('span', 'stepper-date', `lista ${finnishDate(date)}`);
    shown.title = index === dates.length - 1 ? 'Uusin lista, jolla ohjelma on' : `${dates.length - 1 - index} uudempaa listaa, joilla ohjelma on`;
    wrap.append(step('‹', 'Edellinen lista, jolla ohjelma on', index - 1), shown, step('›', 'Seuraava lista, jolla ohjelma on', index + 1));
    return wrap;
}

// One strip: every other programme on the list as a thin tick, the middle half as a band, the
// median as a dark line and this programme as a dot. Hover or arrow keys name the programme under
// the pointer; a click or Enter opens its page.
function drawStrip(container, row, title) {
    container.innerHTML = '';
    const width = Math.max(160, container.clientWidth || 300);
    const height = 52;
    const pad = 10;
    const mid = 18;
    const x = value => pad + (Math.max(0, Math.min(value, row.max)) / (row.max || 1)) * (width - 2 * pad);
    const {stats} = row;
    const root = svg('svg', {width, height, viewBox: `0 0 ${width} ${height}`, role: 'img', class: 'strip'});
    const ownText = row.own.value !== null ? row.format(row.own.value) : row.valueText;
    root.setAttribute('aria-label', `${row.label}: ${title.name} ${ownText}, listan mediaani ${row.format(stats.median)}, keskimmäinen puolikas ${row.format(stats.q1)}–${row.format(stats.q3)}, ${stats.n} ohjelmaa.`);

    root.appendChild(svg('line', {x1: pad, x2: width - pad, y1: mid, y2: mid, class: 'strip-track'}));
    root.appendChild(svg('rect', {x: x(stats.q1), y: mid - 11, width: Math.max(3, x(stats.q3) - x(stats.q1)), height: 22, rx: 3, class: 'strip-band'}));
    const ticks = svg('g', {class: 'strip-ticks'});
    row.entries.forEach(entry => ticks.appendChild(svg('line', {x1: x(entry.value), x2: x(entry.value), y1: mid - 8, y2: mid + 8})));
    root.appendChild(ticks);
    root.appendChild(svg('line', {x1: x(stats.median), x2: x(stats.median), y1: mid - 14, y2: mid + 14, class: 'strip-median'}));

    const axis = svg('g', {class: 'strip-axis'});
    const axisLabel = (value, anchor, text, className) => {
        const label = svg('text', {x: x(value), y: height - 4, 'text-anchor': anchor, class: className || ''});
        label.textContent = text;
        axis.appendChild(label);
        return label;
    };
    axisLabel(0, 'start', row.axisFormat(0));
    axisLabel(row.max, 'end', row.axisFormat(row.max));
    if (row.marker) {
        axis.appendChild(svg('path', {d: `M${x(row.marker.value)},${mid + 13}l-4,6h8z`, class: 'strip-marker'}));
        const label = axisLabel(row.marker.value, 'middle', row.marker.label, 'strip-marker-label');
        label.appendChild(svg('title')).textContent = row.marker.tip;
    }
    root.appendChild(axis);

    const hover = svg('line', {y1: mid - 12, y2: mid + 12, class: 'strip-hover', visibility: 'hidden'});
    root.appendChild(hover);
    // A worked-out figure (≈) is a pale dot with a coloured rim; a programme not on the list is
    // at most the list's last place, an empty dashed ring there
    if (row.own.value !== null) {
        const dot = svg('circle', {cx: x(row.own.value), cy: mid, r: 7, fill: row.color,
            class: row.own.approx ? 'strip-own approx' : 'strip-own'});
        if (row.own.approx) dot.style.stroke = row.color;
        root.appendChild(dot);
    } else if (row.own.ceiling) {
        const ring = svg('circle', {cx: x(row.own.ceiling), cy: mid, r: 6, class: 'strip-own ceiling'});
        ring.style.stroke = row.color;
        root.appendChild(ring);
    }
    const overlay = svg('rect', {x: 0, y: 0, width, height: mid + 16, fill: 'transparent', class: 'strip-overlay'});
    root.appendChild(overlay);
    container.appendChild(root);

    // Everything on the strip, smallest first, for hover and the arrow keys
    const items = [...row.entries.map(entry => ({...entry, own: false}))];
    if (row.own.value !== null) items.push({key: title.key, name: title.name, value: row.own.value, approx: row.own.approx, own: true});
    items.sort((a, b) => a.value - b.value);
    const tip = el('div', 'strip-tip');
    tip.hidden = true;
    container.appendChild(tip);
    container.tabIndex = 0;
    container.setAttribute('aria-label', `${root.getAttribute('aria-label')} Nuolinäppäimet käyvät listan ohjelmat läpi, Enter avaa ohjelman.`);
    let current = -1;

    function show(index) {
        if (!items.length) return;
        current = Math.max(0, Math.min(items.length - 1, index));
        const item = items[current];
        hover.setAttribute('x1', x(item.value));
        hover.setAttribute('x2', x(item.value));
        hover.setAttribute('visibility', item.own ? 'hidden' : 'visible');
        tip.innerHTML = '';
        const place = 1 + items.filter(other => other.value > item.value).length;
        const placeText = row.id === 'split' ? `${place}. nuorin` : row.kind === 'viewers' ? `${place}. listalla` : '';
        tip.append(el('strong', null, item.own ? `${item.name} (tämä ohjelma)` : item.name),
            el('span', null, [item.service, `${item.approx ? '≈' : ''}${row.format(item.value)}`, placeText].filter(Boolean).join(' · ')),
            el('span', 'strip-tip-ref', `Mediaani ${row.format(stats.median)} · keskiarvo ${row.format(stats.mean)}`));
        if (!item.own) tip.appendChild(el('span', 'strip-tip-action', 'Klikkaa: avaa ohjelman sivu'));
        tip.hidden = false;
        const left = Math.min(Math.max(0, x(item.value) - tip.offsetWidth / 2), width - tip.offsetWidth);
        tip.style.left = `${left}px`;
        tip.style.top = `${-tip.offsetHeight - 4}px`;
        container.style.cursor = item.own ? 'default' : 'pointer';
    }

    function hide() {
        hover.setAttribute('visibility', 'hidden');
        tip.hidden = true;
        current = -1;
    }

    function open() {
        const item = items[current];
        if (item && !item.own) location.hash = `#/title/${encodeURIComponent(item.key)}`;
    }

    function nearest(clientX) {
        const box = root.getBoundingClientRect();
        const pointer = clientX - box.left;
        let best = 0;
        items.forEach((item, index) => {
            if (Math.abs(x(item.value) - pointer) < Math.abs(x(items[best].value) - pointer)) best = index;
        });
        return best;
    }

    overlay.addEventListener('pointermove', event => show(nearest(event.clientX)));
    overlay.addEventListener('pointerleave', hide);
    overlay.addEventListener('click', event => {
        show(nearest(event.clientX));
        open();
    });
    container.addEventListener('keydown', event => {
        if (event.key === 'ArrowRight' || event.key === 'ArrowLeft') {
            event.preventDefault();
            // The first press lands on this programme, then steps to its neighbours
            const ownIndex = items.findIndex(item => item.own);
            show(current < 0 ? (ownIndex >= 0 ? ownIndex : items.length - 1) : current + (event.key === 'ArrowRight' ? 1 : -1));
        } else if (event.key === 'Enter') {
            open();
        } else if (event.key === 'Escape') {
            hide();
        }
    });
    container.addEventListener('blur', hide);
}
