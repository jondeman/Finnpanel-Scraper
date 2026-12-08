// Benchmarks for the title page: how a programme compares with the other programmes on the same
// list. A list is one day's Total TV or Online list (14 or 90 days) in one demo: the 20 most
// watched programmes of each of the three groups, 60 in all. The yardstick is the list's median,
// and the usual range is the middle half of the list (lower to upper quartile). A few hits (news,
// a final) lift the average far above a typical programme, so the median is the fairer measure.
// The title page shows a list as a profile: every entry as a bar, largest first, the programme's own
// bar in colour. Its place is Finnpanel's own rank.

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

// Where a place on the list is: "(Total TV -listan) kärkipäässä"
function positionWords(rank, n) {
    if (rank <= 3) return 'kärjessä';
    const share = rank / n;
    if (share <= 0.25) return 'kärkipäässä';
    if (share <= 0.5) return 'yläpuoliskolla';
    if (share <= 0.75) return 'alapuoliskolla';
    return 'loppupäässä';
}

function ageVerdict(share, stats) {
    if (Math.abs(share - stats.median) <= 0.02) return 'Yleisön ikärakenne on listan tavallista tasoa';
    if (share > stats.q3) return 'Yleisö on selvästi nuorempi kuin listan ohjelmilla tavallisesti';
    if (share > stats.median) return 'Yleisö on hieman nuorempi kuin listan ohjelmilla tavallisesti';
    if (share >= stats.q1) return 'Yleisö on hieman vanhempi kuin listan ohjelmilla tavallisesti';
    return 'Yleisö on selvästi vanhempi kuin listan ohjelmilla tavallisesti';
}

// One list in one demo as the list page shows it: every entry, largest first, with Finnpanel's rank
// on the whole list or, for a group's own 20, on that group's list
function listEntries(history, source, period, date, demo, scope) {
    return cached(history, `entries|${source}|${period}|${date}|${demo}|${scope}`, () =>
        (listsOf(history, source, period).get(date) || [])
            .filter(row => row.Demo === demo && inScope(row.Service, scope))
            .map(row => ({key: titleKey(row.Program), name: seriesName(row.Program), service: row.Service, value: Number(row.Viewers),
                rank: Number(scope === 'all' ? row.Rank : (row.GroupRank || row.ServiceRank)), row}))
            .sort((a, b) => b.value - a.value || a.rank - b.rank)
            .map((entry, index) => ({...entry, rank: entry.rank || index + 1})));
}

const STANDING_SOURCES = {totaltv: ['totaltv', '14D'], 'online-14D': ['online', '14D'], 'online-90D': ['online', '90D']};

function listLabel(source, period) {
    return source === 'totaltv' ? 'Total TV' : `Online ${period === '14D' ? '14' : '90'} pv`;
}

// "Ylen, MTV:n ja Nelosen" or "Yle Areenan, MTV Katsomon ja Ruudun"
function listOwners(source) {
    const names = Object.values(GROUPS).map(names => genitive(source === 'totaltv' ? names.group : names.online));
    return `${names.slice(0, -1).join(', ')} ja ${names[names.length - 1]}`;
}

// ---------------------------------------------------------------- Asema listalla

const STANDING_LABELS = {'3+': ['Kaikki 3+', 'kaikki katsojat'], 'Alle 45': ['Alle 45', 'alle 45-vuotiaat'],
    '45+': ['45+', '45 vuotta täyttäneet'], '25-64': ['25–64', '25–64-vuotiaat']};

/**
 * The programme on one list: one row per demo (its figure, Finnpanel's rank and the whole list as
 * bars), then the age and online shares, and the programmes next to it. Returns {section, draws}
 * or null when the programme has never been on a Total TV or Online list. draws render the bars
 * once the section is in the page (they need its width) and again on resize.
 * context: {scope ('all' or a group key), scopeName ('MTV'), redraw}
 */
function renderStanding(title, history, context) {
    const {scope, scopeName, redraw} = context;
    const hasOnline = period => title.online.some(row => row.Period === period);
    const options = [
        ['totaltv', 'Total TV', title.totaltv.length ? null : 'Ohjelma ei ole ollut Total TV -listalla'],
        ['online-14D', 'Online 14 pv', hasOnline('14D') ? null : 'Ohjelma ei ole ollut Online-listalla (14 päivää)'],
        ['online-90D', 'Online 90 pv', hasOnline('90D') ? null : 'Ohjelma ei ole ollut Online-listalla (90 päivää)'],
    ];
    const available = options.filter(([, , disabled]) => !disabled).map(([value]) => value);
    if (!available.length) return null;
    if (!available.includes(titleState.cmpSource)) titleState.cmpSource = available[0];
    const [source, period] = STANDING_SOURCES[titleState.cmpSource];

    // The newest list the programme is on in the chosen demo; in any demo if none
    const ownRows = source === 'totaltv' ? title.totaltv : title.online.filter(row => row.Period === period);
    const datesOf = rows => [...new Set(rows.map(row => row.Date))].sort();
    const demoDates = datesOf(ownRows.filter(row => row.Demo === titleState.demo));
    const dates = demoDates.length ? demoDates : datesOf(ownRows);
    const date = dates[dates.length - 1];
    const lists = listsOf(history, source, period);
    const newest = [...lists.keys()].sort().pop();
    const listRows = lists.get(date) || [];
    const window = rowWindow(listRows[0]);
    const shows = listComparison(history, source, period, date);
    const own = ownShow(shows, title.key);
    const color = SOURCE_COLORS[source];

    const scopeText = scope === 'all' ? `${listOwners(source)} 20 katsotuinta ohjelmaa`
        : `vain ${genitive(source === 'totaltv' ? scopeName : GROUPS[scope].online)} 20 katsotuinta ohjelmaa`;
    const section = card('Asema listalla',
        `${listLabel(source, period)} -lista ${finnishDate(date)}${date === newest ? ' (uusin)' : ''}, ajanjakso ${windowText(window.start, window.end)}. Vertailukohtana ${scopeText}.`);
    const tools = el('div', 'card-tools');
    tools.appendChild(segmented(options, titleState.cmpSource, value => { titleState.cmpSource = value; redraw(); }, 'Lista'));
    section.querySelector('.card-head').appendChild(tools);
    if (date !== newest) {
        section.appendChild(el('p', 'card-note', `Ohjelma ei ole uusimmalla listalla (${finnishDate(newest)}): luvut ovat viimeisimmältä listalta, jolla se on.`));
    }

    // ---- one row per demo, then the shares
    const rows = [];
    DEMO_ORDER.forEach(demo => {
        const entries = listEntries(history, source, period, date, demo, scope);
        if (entries.length < 3) return;
        const stats = distribution(listProgrammes(listRows, demo, scope).map(entry => entry.value));
        const best = entries.find(entry => entry.key === title.key) || null;
        const derived = !best && own && own.values[demo] !== null ? own.values[demo] : null;
        const [label, sub] = STANDING_LABELS[demo];
        rows.push({
            id: demo, kind: 'viewers', label, sub, color, stats, n: entries.length, format: fullNumber,
            items: entries.map(entry => ({...entry, own: entry === best, same: entry !== best && entry.key === title.key})),
            value: best ? best.value : derived, approx: !best && derived !== null,
            ceiling: !best && derived === null && own ? own.ceilings[demo] : null,
            rank: best ? best.rank : null, derivedFrom: !best && own ? own.derived[demo] : null,
        });
    });

    const ages = splitShows(shows, scope);
    if (ages.length >= 3) {
        const mine = own && own.split !== null ? own : null;
        const pool = mine && !ages.includes(mine) ? [...ages, mine] : ages;
        const population = populationShare(listRows);
        rows.push({
            id: 'split', kind: 'share', label: 'Alle 45 -osuus', sub: 'katsojista alle 45-vuotiaita', color: AGE_COLORS['Alle 45'],
            stats: distribution(ages.map(show => show.split)), n: ages.length, format: percent,
            items: pool.map(show => ({key: titleKey(show.program), name: show.name, service: show.service, value: show.split,
                approx: show.splitApprox, own: show === mine, same: show !== mine && titleKey(show.program) === title.key}))
                .sort((a, b) => b.value - a.value),
            value: mine ? mine.split : null, approx: Boolean(mine && mine.splitApprox), ceiling: null,
            marker: population ? {value: population, label: 'väestö'} : null,
        });
    }

    if (source === 'totaltv') {
        const demo = titleState.demo;
        const shares = listOnlineShares(history, date, demo);
        const listed = shares ? shares.filter(item => item.onlineShare !== null && inScope(item.Service, scope)) : [];
        if (listed.length >= 3) {
            const mine = shares.filter(item => titleKey(item.Program) === title.key)
                .sort((a, b) => Number(b.Viewers) - Number(a.Viewers))[0] || null;
            const value = mine ? mine.onlineShare : null;
            rows.push({
                id: 'online', kind: 'share', label: 'Verkossa', sub: `verkkoluku ÷ Total TV -luku (${DEMO_SHORT[demo]})`, color: SOURCE_COLORS.online,
                stats: distribution(listed.map(item => item.onlineShare)), n: listed.length, format: percent,
                items: listed.map(item => ({key: titleKey(item.Program), name: seriesName(item.Program), service: item.Service, value: item.onlineShare,
                    approx: item.onlineShareApprox, own: item === mine, same: item !== mine && titleKey(item.Program) === title.key}))
                    .sort((a, b) => b.value - a.value),
                value, approx: Boolean(mine && mine.onlineShareApprox),
                ceiling: mine && value === null && mine.onlineCeiling ? Math.min(mine.onlineCeiling / Number(mine.Viewers), 1) : null,
            });
        }
    }

    const draws = [];
    const rowItem = (row, labels) => {
        const item = el('li', `standing-row${row.id === titleState.demo ? ' is-selected' : ''}`);
        const label = el('div', 'standing-label', row.label);
        label.appendChild(el('small', null, row.sub));
        const valueText = row.value !== null ? `${row.approx ? '≈' : ''}${row.format(row.value)}`
            : row.ceiling ? `enint. ${row.format(row.ceiling)}` : 'ei tiedossa';
        const value = el('div', row.value === null ? 'standing-value missing' : 'standing-value', valueText);
        const rank = el('div', 'standing-rank');
        if (row.kind === 'viewers') {
            if (row.rank) {
                rank.append(`${row.rank}.`, el('small', null, ` / ${row.n}`));
                rank.title = `${row.rank}. listalla, jolla on ${row.n} ohjelmaa`;
            } else {
                rank.appendChild(el('small', null, 'ei listalla'));
            }
        }
        const compare = el('div', 'standing-compare');
        const median = row.stats.median;
        if (row.kind === 'viewers') {
            if (row.value !== null) {
                compare.append(el('strong', null, ratioText(row.value, median)), ` mediaani (${viewersText(median)})`);
                if (row.approx) compare.append(el('br'), `laskettu: ${row.derivedFrom}`);
            } else {
                compare.append(`mediaani ${viewersText(median)}`);
                if (row.ceiling) compare.append(el('br'), 'ei ryhmän listalla');
            }
        } else {
            compare.append('listan mediaani ', el('strong', null, percent(median)));
            if (row.marker) compare.append(el('br'), `väestössä ${percent(row.marker.value)}`);
            if (row.value === null && row.id === 'online') compare.append(el('br'), 'ei Online-listalla');
            if (row.approx && row.id === 'online') compare.append(el('br'), '≈ eri jaksot tv:ssä ja verkossa');
        }
        const plot = el('div', row.kind === 'share' ? 'profile-plot bullet-plot' : 'profile-plot');
        item.append(label, value, rank, plot, compare);
        draws.push(() => (row.kind === 'share' ? drawBullet(plot, row, title) : drawProfile(plot, row, title, labels)));
        return item;
    };
    const keyOf = items => {
        const key = el('div', 'standing-key');
        key.setAttribute('aria-hidden', 'true');
        items.forEach(([className, keyColor, text]) => {
            const span = el('span');
            const swatch = el('i', className);
            if (keyColor.includes('gradient')) swatch.style.background = keyColor;
            else swatch.style.setProperty('--c', keyColor);
            span.append(swatch, text);
            key.appendChild(span);
        });
        return key;
    };

    // ---- the size of the audience in each demo: the whole list as bars
    const viewerRows = rows.filter(row => row.kind === 'viewers');
    const list = el('ul', 'standing');
    viewerRows.forEach((row, index) => list.appendChild(rowItem(row, index === 0)));
    section.appendChild(list);
    section.appendChild(keyOf([['key-band', color, `${title.name} (värillinen)`],
        ['key-band', cssVar('--list-bar'), 'listan muut ohjelmat suuruusjärjestyksessä'], ['key-dash', cssVar('--ref'), 'listan mediaani']]));

    // ---- the programmes next to this one
    const selected = rows.find(row => row.id === titleState.demo && row.rank) || rows.find(row => row.kind === 'viewers' && row.rank);
    if (selected) {
        const at = selected.items.findIndex(entry => entry.own);
        const near = selected.items.slice(Math.max(0, at - 2), at + 3);
        const box = el('div', 'neighbours');
        box.appendChild(el('h3', null, `Lähimmät listalla (${selected.id === '3+' ? 'kaikki 3+' : DEMO_SHORT[selected.id]})`));
        const ol = el('ol');
        near.forEach(entry => {
            const li = el('li', entry.own ? 'own' : null);
            const name = el('span');
            name.appendChild(entry.key === title.key ? document.createTextNode(entry.name)
                : link(`#/title/${encodeURIComponent(entry.key)}`, entry.name, 'title-link'));
            name.append(' ', el('span', 'n-service', entry.service));
            li.append(el('span', 'n-rank', `${entry.rank}.`), name, el('span', 'n-value', fullNumber(entry.value)));
            ol.appendChild(li);
        });
        box.appendChild(ol);
        section.appendChild(box);
    }

    // ---- who watches: the shares on a 0-100 % scale
    const shareRows = rows.filter(row => row.kind === 'share');
    if (shareRows.length) {
        section.appendChild(el('h3', 'standing-heading', 'Yleisö ja verkkokatselu'));
        const shares = el('ul', 'standing');
        shareRows.forEach(row => shares.appendChild(rowItem(row, false)));
        section.appendChild(shares);
        const colours = shareRows.map(row => row.color);
        const ownKey = colours.length > 1 ? `linear-gradient(90deg, ${colours[0]} 50%, ${colours[1]} 50%)` : colours[0];
        const keys = [['key-band', ownKey, `${title.name}`], ['key-tick', cssVar('--ink'), 'listan mediaani']];
        if (shareRows.some(row => row.marker)) keys.push(['key-dots', cssVar('--ink-2'), 'alle 45-vuotiaiden osuus väestöstä']);
        section.appendChild(keyOf(keys));
    }

    const listParams = new URLSearchParams({view: 'table', date});
    if (period === '90D') listParams.set('period', '90D');
    if (titleState.demo !== '3+') listParams.set('demo', titleState.demo);
    if (scope !== 'all') listParams.set('service', scope);
    const foot = el('p', 'card-foot');
    foot.appendChild(link(`#/${source}?${listParams}`, 'Koko lista taulukkona →'));
    section.appendChild(foot);

    const explain = el('details', 'explain');
    explain.appendChild(el('summary', null, 'Miten luen tätä?'));
    [
        'Palkit ovat listan kaikki ohjelmat suuruusjärjestyksessä, suurin vasemmalla. Tämän ohjelman palkki on värillinen. Vie hiiri palkin päälle (tai käytä nuolinäppäimiä) nähdäksesi ohjelman; klikkaus avaa sen sivun.',
        'Sija on Finnpanelin oma sija. Lista on kunkin kanavan (Online-listalla palvelun) 20 katsotuinta ohjelmaa, yhteensä 60; ”Vertailukohta: vain …” rajaa yhden kanavan 20:een.',
        'Mediaani on listan keskimmäinen ohjelma: puolet on sitä katsotumpia, puolet vähemmän katsottuja. Se kuvaa tavallista listaohjelmaa paremmin kuin keskiarvo, jota muutama suosikki (uutiset, finaalit) nostaa. Jo listan mediaani on suosittu ohjelma.',
        '≈ on laskettu luku: alle 45-vuotiaat ja 45 vuotta täyttäneet ovat yhdessä kaikki katsojat, joten yhdeltä listalta puuttuva luku saadaan kahdesta muusta. Haalea palkki on laskettu, katkoviivainen palkki yläraja.',
        'Yleisö ja verkkokatselu: palkki on ohjelman osuus asteikolla 0–100 %, musta viiva listan mediaani. Alle 45 -osuus on alle 45 ÷ (alle 45 + 45+). Verkossa on ohjelman Online-luku samoilta 14 päivältä jaettuna sen Total TV -luvulla; kumpikin lista kertoo oman katsotuimman jaksonsa, joten ≈ merkitsee, että jaksot ovat eri. Mediaanissa ovat ohjelmat, jotka ovat kummallakin listalla.',
    ].forEach(text => explain.appendChild(el('p', null, text)));
    section.appendChild(explain);
    return {section, draws};
}

// One list as bars, largest first. Hover or the arrow keys name the programme under the pointer;
// a click or Enter opens its page. labels: write "mediaani" (and "väestö") on this row's lines.
function drawProfile(container, row, title, labels) {
    container.innerHTML = '';
    const width = Math.max(140, container.clientWidth || 300);
    const height = window.innerWidth < 650 ? 52 : 60;
    const top = 3;
    const items = [...row.items];
    // A worked-out figure goes where it would fall; an upper bound after the last entry
    if (row.value !== null && !items.some(item => item.own)) {
        items.push({key: title.key, name: title.name, value: row.value, own: true, approx: true});
        items.sort((a, b) => b.value - a.value);
    } else if (row.value === null && row.ceiling) {
        items.push({key: title.key, name: title.name, value: row.ceiling, own: true, ceiling: true});
    }
    const n = items.length;
    const gap = n > 40 ? 1 : 2;
    const step = (width + gap) / n;
    const barWidth = Math.max(1, step - gap);
    // Every bar from zero at its true height: a few hits tower over the rest, and that is the list
    const max = Math.max(1, ...items.map(item => item.value));
    const y = value => height - (Math.min(value, max) / max) * (height - top);
    const root = svg('svg', {width, height, viewBox: `0 0 ${width} ${height}`, role: 'img', class: 'profile'});
    const ownText = row.value !== null ? `${row.approx ? 'noin ' : ''}${row.format(row.value)}` : row.ceiling ? `enintään ${row.format(row.ceiling)}` : 'ei tiedossa';
    root.setAttribute('aria-label', `${row.label}: ${title.name} ${ownText}${row.rank ? `, sija ${row.rank}/${row.n}` : ''}. Listan mediaani ${row.format(row.stats.median)}.`);

    items.forEach((item, index) => {
        const barHeight = Math.max(1.5, height - y(item.value));
        const rect = svg('rect', {x: index * step, y: height - barHeight, width: barWidth, height: barHeight});
        if (item.own || item.same) {
            rect.setAttribute('class', item.ceiling ? 'bar-ceiling' : item.approx ? 'bar-approx' : item.same ? 'bar-same' : 'bar-own');
            rect.setAttribute('fill', item.ceiling ? 'none' : row.color);
            if (item.ceiling || item.approx) rect.style.stroke = row.color;
        } else {
            rect.setAttribute('class', 'bar-other');
        }
        root.appendChild(rect);
        // A low bar is hard to find among 60: a small ink arrow points at it
        if (item.own && height - barHeight > 14) {
            const cx = index * step + barWidth / 2;
            const tip = height - barHeight - 3;
            root.appendChild(svg('path', {d: `M${cx - 4} ${tip - 6}L${cx + 4} ${tip - 6}L${cx} ${tip}Z`, class: 'profile-marker'}));
        }
    });
    const line = (value, className, text) => {
        root.appendChild(svg('line', {x1: 0, x2: width, y1: y(value), y2: y(value), class: className}));
        if (!labels) return;
        const label = svg('text', {x: width, y: y(value) - 3, 'text-anchor': 'end', class: 'profile-label'});
        label.textContent = text;
        root.appendChild(label);
    };
    line(row.stats.median, 'profile-median', `mediaani ${compact(row.stats.median)}`);
    const hover = svg('rect', {y: 0, width: barWidth + 2, height, class: 'profile-hover', visibility: 'hidden'});
    const overlay = svg('rect', {x: 0, y: 0, width, height, fill: 'transparent'});
    root.append(hover, overlay);
    container.appendChild(root);

    const tip = el('div', 'profile-tip');
    tip.hidden = true;
    container.appendChild(tip);
    container.tabIndex = 0;
    container.setAttribute('aria-label', `${root.getAttribute('aria-label')} Nuolinäppäimet käyvät listan läpi, Enter avaa ohjelman.`);
    let current = -1;

    function show(index) {
        current = Math.max(0, Math.min(n - 1, index));
        const item = items[current];
        hover.setAttribute('x', current * step - 1);
        hover.setAttribute('visibility', 'visible');
        tip.innerHTML = '';
        const figure = item.ceiling ? `ei listalla, enintään ${row.format(item.value)}` : `${item.approx ? '≈' : ''}${row.format(item.value)}`;
        const place = row.kind === 'viewers' && item.rank ? `${item.rank}. listalla` : '';
        tip.append(el('strong', null, item.key === title.key ? `${item.name} (tämä ohjelma)` : item.name),
            el('span', null, [item.service, figure, place].filter(Boolean).join(' · ')));
        if (item.key !== title.key) tip.appendChild(el('span', 'tip-action', 'Klikkaa: avaa ohjelman sivu'));
        tip.hidden = false;
        const center = current * step + barWidth / 2;
        tip.style.left = `${Math.min(Math.max(0, center - tip.offsetWidth / 2), width - tip.offsetWidth)}px`;
        tip.style.top = `${-tip.offsetHeight - 6}px`;
        container.style.cursor = item.key === title.key ? 'default' : 'pointer';
    }

    function hide() {
        hover.setAttribute('visibility', 'hidden');
        tip.hidden = true;
        current = -1;
    }

    function open() {
        const item = items[current];
        if (item && item.key !== title.key) location.hash = `#/title/${encodeURIComponent(item.key)}`;
    }

    const nearest = clientX => Math.floor((clientX - root.getBoundingClientRect().left) / step);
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
            show(current < 0 ? Math.max(ownIndex, 0) : current + (event.key === 'ArrowRight' ? 1 : -1));
        } else if (event.key === 'Enter') {
            open();
        } else if (event.key === 'Escape') {
            hide();
        }
    });
    container.addEventListener('blur', hide);
}

// A share on its whole 0-100 % scale: the programme as a bar from zero, the list's median as a
// dark tick and, for the age share, the population as a dotted tick. Every value is also in the row's text.
function drawBullet(container, row, title) {
    container.innerHTML = '';
    const width = Math.max(140, container.clientWidth || 300);
    const height = 34;
    const mid = 11;
    const x = value => (Math.max(0, Math.min(value, 1))) * (width - 1);
    const root = svg('svg', {width, height, viewBox: `0 0 ${width} ${height}`, role: 'img', class: 'bullet'});
    const ownText = row.value !== null ? `${row.approx ? 'noin ' : ''}${percent(row.value)}` : 'ei tiedossa';
    root.setAttribute('aria-label', `${row.label}: ${title.name} ${ownText}, listan mediaani ${percent(row.stats.median)}${row.marker ? `, väestössä ${percent(row.marker.value)}` : ''}.`);
    root.appendChild(svg('rect', {x: 0, y: mid - 5, width, height: 10, class: 'bullet-track'}));
    if (row.value !== null) {
        const bar = svg('rect', {x: 0, y: mid - 5, width: Math.max(2, x(row.value)), height: 10, fill: row.color,
            class: row.approx ? 'bullet-own approx' : 'bullet-own'});
        if (row.approx) bar.style.stroke = row.color;
        root.appendChild(bar);
    }
    root.appendChild(svg('line', {x1: x(row.stats.median), x2: x(row.stats.median), y1: mid - 9, y2: mid + 9, class: 'bullet-median'}));
    if (row.marker) root.appendChild(svg('line', {x1: x(row.marker.value), x2: x(row.marker.value), y1: mid - 9, y2: mid + 9, class: 'bullet-marker'}));
    [0, 0.25, 0.5, 0.75, 1].forEach(value => {
        const tick = svg('text', {x: x(value), y: height - 1, 'text-anchor': value === 0 ? 'start' : value === 1 ? 'end' : 'middle', class: 'bullet-tick'});
        tick.textContent = percent(value);
        root.appendChild(tick);
    });
    container.appendChild(root);
}
