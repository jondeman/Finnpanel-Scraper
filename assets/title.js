// Title page: everything known about one programme. Total TV (TV + online, from 2026-11-24),
// the online lists (Yle Areena, MTV Katsomo, Ruutu: 3+ since 2024-08-30, every demo since
// 2026-10-07) and its linear airings (the weekly broadcast lists, collected from week 38/2026).
// The page answers first (one sentence and four figures), then shows where the programme stands on
// its list, how it has done over time, how old its audience is, and every figure behind it.

// Colours come from the stylesheet, so each is defined once (assets/dashboard.css)
const cssVar = name => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const SOURCE_COLORS = {totaltv: cssVar('--src-totaltv'), online: cssVar('--src-online'), tv: cssVar('--src-linear')};
const AGE_COLORS = {'Alle 45': cssVar('--under45'), '45+': cssVar('--over45')};
// scope: compare with the whole list ('all') or the programme's own group ('own').
// range: the time charts' span ('season' is the programme's latest run of list appearances).
// cmpSource: the list of Asema listalla (null: the list the summary speaks of, see headlineList).
const TITLE_DEFAULTS = {demo: '3+', range: 'season', window: '14D', scope: 'all', cmpSource: null, dataTab: 'totaltv'};
const titleState = {key: null, ...TITLE_DEFAULTS, showAll: {}};
let titleCharts = [];

function byDateBest(rows) {
    // One point per list date: the best entry (several Ruutu episodes of one series can make a list)
    const best = new Map();
    rows.forEach(row => {
        const current = best.get(row.Date);
        if (!current || Number(row.Viewers) > Number(current.Viewers)) best.set(row.Date, row);
    });
    return [...best.values()].sort((a, b) => a.Date.localeCompare(b.Date));
}

// Linear airings are compared on one measure at a time: the 7-day figure where Finnpanel has
// published it for every airing compared, else the same-day figure
function bestAiring(airings) {
    const with7d = airings.filter(airing => Number(airing.Viewers7d));
    const use7d = with7d.length > 0;
    const value = airing => Number(use7d ? airing.Viewers7d : airing.ViewersSameDay);
    const best = (use7d ? with7d : airings).reduce((a, b) => (value(b) > value(a) ? b : a));
    return {airing: best, value: value(best), measure: use7d ? '7 vrk' : 'samana päivänä'};
}

function airingWhen(airing, withYear = false) {
    return `${airing.Channel} ${WEEKDAY_NAMES[airing.Weekday] || airing.Weekday} ${finnishDate(airing.Date, withYear)} klo ${airing.Time}`;
}

function segmented(options, value, onChange, label) {
    const group = el('div', 'segmented');
    group.setAttribute('role', 'group');
    group.setAttribute('aria-label', label);
    options.forEach(([optionValue, text, disabled]) => {
        const button = el('button', null, text);
        button.type = 'button';
        button.setAttribute('aria-pressed', String(optionValue === value));
        if (disabled) {
            button.disabled = true;
            button.title = disabled;
        }
        button.addEventListener('click', () => onChange(optionValue));
        group.appendChild(button);
    });
    return group;
}

function capitalize(text) {
    return text[0].toUpperCase() + text.slice(1);
}

function swatch(className, color) {
    const key = el('i', className);
    key.style.setProperty('--c', color);
    return key;
}

// The back link names where it goes
function backLink() {
    return link(lastListRoute, lastListRoute.startsWith('#/online') ? '← Online-lista' : '← Total TV -lista', 'back-link');
}

async function renderTitlePage(key) {
    const page = document.getElementById('titlePage');
    if (titleState.key !== key) {
        Object.assign(titleState, {key, ...TITLE_DEFAULTS, showAll: {}});
        window.scrollTo(0, 0);
    }
    if (!page.dataset.key || page.dataset.key !== key) {
        page.innerHTML = '';
        page.appendChild(el('p', 'title-loading', 'Ladataan ohjelman historiaa…'));
    }
    page.dataset.key = key;
    let history;
    try {
        history = await loadHistory();
    } catch (error) {
        page.innerHTML = '';
        page.appendChild(el('p', 'title-loading', `Historiaa ei voitu ladata: ${error.message}`));
        return;
    }
    if (titleState.key !== key) return; // another title was opened meanwhile
    const title = history.titles.get(key);
    page.innerHTML = '';
    page.appendChild(backLink());
    if (!title) {
        page.appendChild(el('h1', 'title-name', 'Ohjelmaa ei löytynyt'));
        page.appendChild(el('p', 'title-facts', 'Millään listalla ei ole tämännimistä ohjelmaa. Kokeile hakua yläkulmassa.'));
        return;
    }
    document.title = `${title.name} · Finnpanel Dashboard`;
    drawTitle(page, title, history);
}

function drawTitle(page, title, history) {
    const demo = titleState.demo;
    const airings = [...title.tv].sort((a, b) => a.Date.localeCompare(b.Date) || a.Time.localeCompare(b.Time));
    const redraw = () => drawTitleAgain(title, history);

    // ---- what the programme is
    const header = el('header', 'title-header');
    header.appendChild(el('h1', 'title-name', title.name));
    const groups = [...new Set([...title.totaltv, ...title.online].map(row => groupKeyOf(row.Service)).filter(Boolean))]
        .map(key => GROUPS[key].group);
    const services = [...new Set(title.online.map(row => row.Service))];
    const channels = [...new Set(title.tv.map(row => row.Channel))];
    header.appendChild(el('p', 'title-facts', [groups.join(', '), services.length ? `verkossa ${services.join(', ')}` : '',
        channels.length ? `tv:ssä ${channels.join(', ')}` : ''].filter(Boolean).join(' · ')));
    page.appendChild(header);

    // ---- the two choices that apply to the whole page, and the way to each section
    const controls = el('div', 'title-controls');
    const group = (label, control) => {
        const wrap = el('div', 'filter');
        wrap.append(el('span', 'filter-label', label), control);
        return wrap;
    };
    const demosWithData = new Set([...title.totaltv, ...title.online].map(row => row.Demo));
    controls.appendChild(group('Kohderyhmä', segmented(DEMO_ORDER.map(option => [option, option === '3+' ? 'Kaikki 3+' : DEMO_SHORT[option],
        demosWithData.has(option) ? null : 'Ohjelma ei ole tämän kohderyhmän listoilla']), demo, value => { titleState.demo = value; redraw(); }, 'Kohderyhmä')));
    // What the programme is compared with: the whole list, or its own channel's 20
    const ownGroup = primaryGroup(title);
    const scope = titleState.scope === 'own' && ownGroup ? ownGroup : 'all';
    const scopeName = ownGroup ? GROUPS[ownGroup].group : '';
    if (ownGroup) {
        const scopeControl = group('Vertailukohta', segmented([['all', 'Koko lista (60)'], ['own', `Vain ${scopeName} (20)`]], scope === 'all' ? 'all' : 'own',
            value => { titleState.scope = value; redraw(); }, 'Vertailukohta'));
        scopeControl.title = `Verrataanko ohjelmaa koko listaan (Yle, MTV ja Nelonen, 60 ohjelmaa) vai vain ${genitive(scopeName)} 20 ohjelmaan`;
        controls.appendChild(scopeControl);
    }
    const jump = el('nav', 'jump-links');
    jump.setAttribute('aria-label', 'Sivun osiot');
    controls.appendChild(jump);
    const benchmark = {scope, scopeName};

    // ---- the answer first, then the choices (they stay at the top of a wide screen while scrolling)
    page.appendChild(renderSummary(title, history, airings, benchmark));
    page.appendChild(controls);

    const sections = [];
    const drawCharts = [];
    const addSection = (section, label) => {
        sections.push([section, label]);
        page.appendChild(section);
    };

    // ---- where it stands on its list: at first the same list the summary speaks of
    if (!titleState.cmpSource) {
        const found = headlineList(title, demo);
        if (found && found.source === 'online') {
            titleState.cmpSource = `online-${found.period}`;
            titleState.window = found.period;
        } else if (found) titleState.cmpSource = 'totaltv';
    }
    const standing = renderStanding(title, history, {scope, scopeName, redraw});
    if (standing) {
        addSection(standing.section, 'Asema listalla');
        drawCharts.push(...standing.draws);
    }

    // ---- over time
    const range = chartRange(title, history, airings);
    const evolution = renderEvolution(title, history, airings, benchmark, range, redraw);
    addSection(evolution.section, 'Kehitys');
    drawCharts.push(...evolution.draws);

    const ages = renderAges(title, history, benchmark, range, redraw);
    if (ages) {
        addSection(ages.section, 'Yleisön ikä');
        drawCharts.push(...ages.draws);
    }

    // ---- linear airings
    if (airings.length) addSection(renderAirings(title, airings), 'Tv-lähetykset');

    // ---- episodes
    const episodes = episodeRows(title);
    if (episodes.length) {
        const episodesCard = card('Katsotuimmat jaksot', 'Listoilla nimetyt jaksot ja kunkin paras luku kaikista katsojista (3+). Online-listojen jaksonimet kerätään 24.11.2026 alkaen; Ruudun nimissä kausi ja jakso ovat mukana.');
        const peak = (value, date, missing) => {
            if (!value) return el('span', 'muted', missing);
            const cell = el('span', null, fullNumber(value));
            cell.append(' ', el('span', 'muted', `lista ${finnishDate(date, false)}`));
            return cell;
        };
        episodesCard.appendChild(table([['Jakso'], ['Total TV, paras', 'num'], ['Online 14 pv, paras', 'num'], ['Ensimmäinen ja viimeinen listapäivä']],
            episodes.map(item => [item.episode, peak(item.totaltv, item.totaltvDate, 'ei listalla'), peak(item.online, item.onlineDate, 'ei listalla'),
                item.first === item.last ? finnishDate(item.first) : `${finnishDate(item.first, false)}–${finnishDate(item.last)}`]),
            'episodes', 10));
        addSection(episodesCard, 'Jaksot');
    }

    // ---- every row, folded away
    addSection(renderDataCard(title), 'Kaikki luvut');
    page.appendChild(renderCoverage(title, history, airings));

    sections.forEach(([section, label]) => {
        const button = el('button', 'jump', label);
        button.type = 'button';
        button.addEventListener('click', () => {
            if (section.tagName === 'DETAILS') section.open = true;
            section.scrollIntoView({behavior: 'smooth', block: 'start'});
        });
        jump.appendChild(button);
    });
    drawCharts.forEach(draw => draw());
    titleCharts = drawCharts;
}

function drawTitleAgain(title, history) {
    const page = document.getElementById('titlePage');
    const scroll = window.scrollY;
    page.innerHTML = '';
    page.appendChild(backLink());
    drawTitle(page, title, history);
    window.scrollTo(0, scroll);
}

function card(heading, note) {
    const section = el('section', 'card');
    const head = el('div', 'card-head');
    const text = el('div');
    text.append(el('h2', null, heading));
    if (note) text.appendChild(el('p', 'card-note', note));
    head.appendChild(text);
    section.appendChild(head);
    return section;
}

function num(value) {
    return value ? fullNumber(value) : '–';
}

// The programme's main group (yle, mtv, sanoma) over all its list rows, for "Vertailukohta: vain MTV"
function primaryGroup(title) {
    const counts = new Map();
    [...title.totaltv, ...title.online].forEach(row => {
        const key = groupKeyOf(row.Service);
        if (key) counts.set(key, (counts.get(key) || 0) + 1);
    });
    const top = [...counts.entries()].sort((a, b) => b[1] - a[1])[0];
    return top ? top[0] : null;
}

// ---------------------------------------------------------------- the answer: one sentence, four figures

// The list the headline figure comes from: the newest Total TV list the programme is on in the
// chosen demo, else the newest Online list it is on (the 14-day one when both are as new)
function headlineList(title, demo) {
    const total = byDateBest(title.totaltv.filter(row => row.Demo === demo));
    if (total.length) return {source: 'totaltv', period: '14D', row: total[total.length - 1]};
    const newest = period => byDateBest(title.online.filter(row => row.Demo === demo && row.Period === period)).pop();
    const [short, long] = [newest('14D'), newest('90D')];
    if (short && (!long || short.Date >= long.Date)) return {source: 'online', period: '14D', row: short};
    return long ? {source: 'online', period: '90D', row: long} : null;
}

// "listan mediaani", or the median of the group's own list: "MTV:n listan mediaani" for Total TV,
// "MTV Katsomon listan mediaani" for Online
function medianLabel(benchmark, source) {
    if (benchmark.scope === 'all') return 'listan mediaani';
    return `${genitive(source === 'totaltv' ? benchmark.scopeName : GROUPS[benchmark.scope].online)} listan mediaani`;
}

function figure(label, value, notes, options = {}) {
    const box = el('div', `figure${options.hero ? ' figure-hero' : ''}`);
    const head = el('span', 'figure-label');
    if (options.swatch) head.appendChild(options.swatch);
    head.append(label);
    const valueBox = el('span', options.missing ? 'figure-value missing' : 'figure-value');
    valueBox.append(value);
    box.append(head, valueBox);
    notes.filter(note => note && note.length !== 0).forEach(note => {
        const line = el('span', 'figure-note');
        line.append(...[].concat(note));
        box.appendChild(line);
    });
    return box;
}

// Why an online share is approximate: Total TV and the online list name their own most-watched episode
function approxEpisodes(share) {
    if (!share.onlineShareApprox) return '';
    // An episode "name" that is just the programme's name says nothing
    const named = text => (text && titleKey(text) !== titleKey(share.Program) ? text : '');
    const tvEpisode = named(share.Episode);
    const webEpisode = named(share.online.episode);
    if (tvEpisode && webEpisode) return `≈ eri jaksot: verkossa ”${webEpisode}”, Total TV:ssä ”${tvEpisode}”`;
    return Number(share.online.viewers) > Number(share.Viewers) ? '≈ verkkoluku on Total TV -lukua suurempi' : '≈ verkkoluku on toisesta jaksosta';
}

function renderSummary(title, history, airings, benchmark) {
    const wrap = el('section', 'summary');
    wrap.setAttribute('aria-label', 'Yhteenveto');
    const lead = el('p', 'lead');
    const figures = el('div', 'figures');
    const demo = titleState.demo;
    const found = headlineList(title, demo);

    if (found) {
        const {source, period, row} = found;
        const window = rowWindow(row);
        const lists = listsOf(history, source, period);
        const newest = [...lists.keys()].sort().pop();
        const current = row.Date === newest;
        const entries = listEntries(history, source, period, row.Date, demo, benchmark.scope);
        const mine = entries.find(entry => entry.key === title.key);
        const rank = mine ? mine.rank : Number(row.Rank);
        const n = entries.length;
        const median = listMedians(history, source, period, demo, benchmark.scope).find(item => item.date === row.Date);
        const value = Number(row.Viewers);
        const days = period === '14D' ? '14' : '90';
        const medianName = medianLabel(benchmark, source);
        const tense = text => (current ? text : text.replace(' on ', ' oli '));
        const own = benchmark.scope !== 'all';
        // "Total TV -listan", "MTV:n Total TV -listan", "14 päivän Online-listan", "Yle Areenan 14 päivän listan"
        const listName = source === 'totaltv' ? `${own ? `${genitive(benchmark.scopeName)} ` : ''}Total TV -listan`
            : own ? `${genitive(GROUPS[benchmark.scope].online)} ${days} päivän listan` : `${days} päivän Online-listan`;
        const demoName = {'Alle 45': 'alle 45-vuotiaiden', '45+': '45 vuotta täyttäneiden', '25-64': '25–64-vuotiaiden'}[demo];

        // "Kuokkavieras Kataja on Total TV -listan kärkipäässä: 10. sija 60 ohjelmasta, katsojia 1,5 × listan mediaani."
        lead.append(`${title.name} ${current ? 'on' : `oli ${finnishDate(row.Date)}`} ${demoName ? `${demoName} ` : ''}${listName} ${positionWords(rank, n)}: `,
            el('strong', null, `${rank}. sija ${n} ohjelmasta`));
        if (median) lead.append(', katsojia ', el('strong', null, `${ratioText(value, median.median)} ${medianName}`));
        lead.append('. ');
        const shows = listComparison(history, source, period, row.Date);
        const ownEntry = ownShow(shows, title.key);
        const splitStats = listSplits(history, source, period, benchmark.scope).find(item => item.date === row.Date);
        if (ownEntry && ownEntry.split !== null && splitStats) lead.append(`${tense(ageVerdict(ownEntry.split, splitStats))}.`);

        // 1. the headline figure
        const sourceLabel = source === 'totaltv' ? 'Total TV, tv ja verkko yhteensä' : `Online, ${days} päivää`;
        const otherRank = own ? `${row.Rank}. yhteisellä listalla`
            : source === 'totaltv' ? `${row.GroupRank}. ${genitive(row.Group)} listalla` : `${row.ServiceRank}. ${genitive(row.Service)} listalla`;
        const heroValue = el('span', null, fullNumber(value));
        heroValue.append(' ', el('span', 'figure-unit', 'katsojaa'));
        figures.appendChild(figure(`${sourceLabel}${demo === '3+' ? '' : ` · ${DEMO_SHORT[demo]}`}`, heroValue, [
            `${windowText(window.start, window.end)}${current ? '' : ` · viimeksi listalla ${finnishDate(row.Date)}`}`,
            [el('strong', null, `${rank}. sija ${n} ohjelmasta`), ` · ${otherRank}`],
            median ? [el('strong', null, ratioText(value, median.median)), ` ${medianName} (${viewersText(median.median)})`] : '',
            source === 'online' ? 'ei Total TV -listalla' : '',
        ], {hero: true, swatch: swatch('key-line', SOURCE_COLORS[source])}));

        // 2. how much of it is online (Total TV), or the online peak
        if (source === 'totaltv') {
            const shares = listOnlineShares(history, row.Date, demo);
            if (shares) {
                const mineShare = shares.filter(item => titleKey(item.Program) === title.key)
                    .sort((a, b) => Number(b.Viewers) - Number(a.Viewers))[0];
                const listed = shares.filter(item => item.onlineShare !== null && inScope(item.Service, benchmark.scope));
                const usual = listed.length >= 3 ? distribution(listed.map(item => item.onlineShare)).median : null;
                const usualText = usual !== null ? ` · ${medianName} ${percent(usual)}` : '';
                if (mineShare && mineShare.online) {
                    figures.appendChild(figure(`Verkossa · ${mineShare.online.service}`, fullNumber(mineShare.online.viewers), [
                        [el('strong', null, `${mineShare.onlineShareApprox ? '≈' : ''}${percent(mineShare.onlineShare)}`), ` Total TV -luvusta${usualText}`],
                        approxEpisodes(mineShare),
                        `${mineShare.online.rank}. ${genitive(mineShare.online.service)} listalla`,
                    ], {swatch: swatch('key-line', SOURCE_COLORS.online)}));
                } else {
                    figures.appendChild(figure('Verkossa', 'ei listalla', [
                        'ei Online-listan kärki-20:ssä',
                        mineShare && mineShare.onlineCeiling ? `verkossa enintään ${fullNumber(mineShare.onlineCeiling)}` : '',
                    ], {missing: true, swatch: swatch('key-line', SOURCE_COLORS.online)}));
                }
            }
        } else {
            const rows = byDateBest(title.online.filter(item => item.Demo === demo && item.Period === period));
            const peak = rows.reduce((a, b) => (Number(b.Viewers) > Number(a.Viewers) ? b : a));
            if (peak.Date !== row.Date) {
                const peakWindow = rowWindow(peak);
                figures.appendChild(figure(`Paras Online-luku, ${days} pv`, fullNumber(peak.Viewers),
                    [`ajanjakso ${windowText(peakWindow.start, peakWindow.end)}`], {swatch: swatch('key-line', SOURCE_COLORS.online)}));
            }
        }

        // 3. how young the audience is
        if (splitStats) {
            const population = populationShare(lists.get(row.Date) || []);
            const known = ownEntry && ownEntry.split !== null;
            figures.appendChild(figure('Alle 45-vuotiaita katsojista',
                known ? `${ownEntry.splitApprox ? '≈' : ''}${percent(ownEntry.split)}` : 'ei tiedossa', [
                    `${medianName} ${percent(splitStats.median)}`,
                    population ? `väestössä ${percent(population)}` : '',
                ], {missing: !known, swatch: swatch('key-band', AGE_COLORS['Alle 45'])}));
        }

        // 4. the best airing in the same days
        const inWindow = airings.filter(airing => airing.Date >= window.start && airing.Date <= window.end);
        if (inWindow.length) {
            const best = bestAiring(inWindow);
            const pending = best.measure === '7 vrk' ? inWindow.filter(airing => !Number(airing.Viewers7d)).length : 0;
            figures.appendChild(figure(`Paras tv-lähetys ${windowText(window.start, window.end)}`, fullNumber(best.value), [
                airingWhen(best.airing),
                `kaikki 3+ · katsottu ${best.measure === '7 vrk' ? '7 vrk:ssa' : 'samana päivänä'}`,
                pending ? `7 vrk:n luku tulossa ${pending} lähetykselle` : '',
            ], {swatch: swatch('key-dot', SOURCE_COLORS.tv)}));
        } else if (airings.length) {
            const latest = bestAiring([airings[airings.length - 1]]);
            figures.appendChild(figure('Uusin tv-lähetys', fullNumber(latest.value),
                [airingWhen(latest.airing, true), `kaikki 3+, katsottu ${latest.measure}`], {swatch: swatch('key-dot', SOURCE_COLORS.tv)}));
        }
    } else if (airings.length) {
        const best = bestAiring(airings);
        lead.append(`${title.name} ei ole ollut Total TV- eikä Online-listojen kärki-20:ssä. Paras tv-lähetys on ollut `,
            el('strong', null, `${fullNumber(best.value)} katsojaa`), ` (${airingWhen(best.airing, true)}, ${best.measure}).`);
        figures.appendChild(figure('Paras tv-lähetys', fullNumber(best.value),
            [airingWhen(best.airing, true), `kaikki 3+, katsottu ${best.measure}`, `${airings.length} lähetystä viikkolistoilla`],
            {hero: true, swatch: swatch('key-dot', SOURCE_COLORS.tv)}));
    } else {
        lead.append(`Ohjelma ei ole kohderyhmän ${DEMO_SHORT[demo]} listoilla. Valitse toinen kohderyhmä.`);
    }
    if (lead.childNodes.length) wrap.appendChild(lead);
    if (figures.children.length) wrap.appendChild(figures);
    return wrap;
}

// ---------------------------------------------------------------- time span of the charts

const RANGE_OPTIONS = [['season', 'Viimeisin kausi'], ['365', '1 vuosi'], ['all', 'Koko historia']];

// The charts end at the newest figure there is: the end of the newest list's window (one or two
// days before the list date, it varies) or the newest airing. "Viimeisin kausi" starts where the
// programme's latest run of appearances starts (a gap of six weeks ends a run), at most half a
// year back, and ends three weeks after its last appearance.
function chartRange(title, history, airings) {
    const demo = titleState.demo;
    const lastEnd = [['totaltv', '14D'], ['online', '14D']].map(([source, period]) => {
        const rows = listsOf(history, source, period).get(history.listDates[source].slice(-1)[0]);
        return rows && rows.length ? rowWindow(rows[0]).end : '';
    }).concat(history.manifest.tv.last || '').filter(Boolean).sort().slice(-1)[0];
    const newest = parseIso(lastEnd).getTime();
    const ms = text => parseIso(text).getTime();
    const appearances = [
        ...title.totaltv.filter(row => row.Demo === demo).map(row => row.PeriodEnd),
        ...title.online.filter(row => row.Demo === demo).map(row => rowWindow(row).end),
        ...airings.map(row => row.Date),
    ].filter(Boolean).sort();
    if (!appearances.length) return {from: newest - 90 * DAY_MS, to: newest, last: null};
    const last = appearances[appearances.length - 1];
    let from;
    let to = newest;
    if (titleState.range === 'season') {
        let start = appearances.length - 1;
        while (start > 0 && ms(appearances[start]) - ms(appearances[start - 1]) <= 42 * DAY_MS) start -= 1;
        to = Math.min(newest, ms(last) + 21 * DAY_MS);
        from = Math.max(ms(appearances[start]) - 4 * DAY_MS, to - 183 * DAY_MS);
    } else if (titleState.range === '365') {
        from = newest - 365 * DAY_MS;
    } else {
        from = ms(appearances[0]) - 7 * DAY_MS;
    }
    // At least three weeks, so a short run still reads as a line in time
    from = Math.min(from, to - 21 * DAY_MS);
    return {from, to, last};
}

// ---------------------------------------------------------------- Kehitys: two aligned panels

function renderEvolution(title, history, airings, benchmark, range, redraw) {
    const demo = titleState.demo;
    const phone = window.innerWidth < 650;
    const onLists = title.totaltv.length + title.online.length > 0;
    const section = card('Katsojamäärän kehitys', onLists
        ? `${DEMO_LABELS[demo]}. Jokainen piste on listan katsotuin jakso, piirrettynä ajanjakson viimeiselle päivälle; viiva katkeaa, kun ohjelma ei ollut kärki-20:ssä. Harmaa katkoviiva on listan mediaani samoina päivinä.`
        : 'Ohjelman lähetykset Finnpanelin viikkolistoilla, kaikki katsojat (3+).');
    const tools = el('div', 'card-tools');
    tools.appendChild(segmented(RANGE_OPTIONS, titleState.range, value => { titleState.range = value; redraw(); }, 'Aikaväli'));
    section.querySelector('.card-head').appendChild(tools);
    const draws = [];
    const refColor = cssVar('--ref');
    const againstMedian = (source, value, median) => (median ? `${ratioText(value, median.median)} ${medianLabel(benchmark, source)} (${viewersText(median.median)})` : '');
    // The list's median on the days the programme is on the list, so the two can be compared point by point
    const medianSeries = (source, medians, dates) => ({id: 'median', label: capitalize(medianLabel(benchmark, source)), color: refColor,
        kind: 'line', dash: true, reference: true, endLabel: 'mediaani', gapDays: 2,
        points: medians.filter(item => dates.has(item.date)).map(item => ({t: parseIso(item.end).getTime(), y: Math.round(item.median / 1000) * 1000,
            lines: [`puolet listan ohjelmista ${viewersText(item.q1)}–${viewersText(item.q3)}`]}))});
    const addPanel = (titleText, small, series, height, control) => {
        const panel = el('div', 'panel');
        const head = el('div', 'panel-head');
        const heading = el('h3', 'panel-title', titleText);
        if (small) heading.append(' ', el('small', null, small));
        head.appendChild(heading);
        if (control) head.appendChild(control);
        const box = el('div', 'chart-box');
        panel.append(head, box);
        section.appendChild(panel);
        draws.push(() => renderTimeChart(box, series, {from: range.from, to: range.to, height,
            describe: `${title.name}: ${titleText}`, emptyText: 'Ei lukuja tällä aikavälillä.'}));
    };

    // ---- Total TV, with the linear airings
    const totaltv = byDateBest(title.totaltv.filter(row => row.Demo === demo));
    const showAirings = demo === '3+' && airings.length > 0;
    if (totaltv.length || showAirings) {
        const medians = totaltv.length ? listMedians(history, 'totaltv', '14D', demo, benchmark.scope) : [];
        const medianOn = new Map(medians.map(item => [item.date, item]));
        const series = [];
        if (totaltv.length) {
            series.push({id: 'totaltv', label: title.name, color: SOURCE_COLORS.totaltv, kind: 'line', gapDays: 2,
                points: totaltv.map(row => ({t: parseIso(row.PeriodEnd).getTime(), y: Number(row.Viewers),
                    lines: [againstMedian('totaltv', Number(row.Viewers), medianOn.get(row.Date)),
                        `${row.Rank}. yhteisellä listalla, ${row.GroupRank}. ${genitive(row.Group)} listalla`,
                        `ajanjakso ${windowText(row.PeriodStart, row.PeriodEnd)}`, row.Episode].filter(Boolean)}))});
            series.push(medianSeries('totaltv', medians, new Set(totaltv.map(row => row.Date))));
        }
        if (showAirings) {
            const airingPoint = (row, value) => ({t: parseIso(row.Date).getTime(), y: value,
                lines: [airingWhen(row), `tavoittavuus ${fullNumber(row.Reach)}`,
                    row.Viewers7d ? `samana päivänä ${fullNumber(row.ViewersSameDay)}` : '7 vrk:n lukua ei ole vielä julkaistu']});
            series.push({id: 'tv7', label: 'tv-lähetys, 7 vrk', color: SOURCE_COLORS.tv, kind: 'dots',
                points: airings.filter(row => Number(row.Viewers7d)).map(row => airingPoint(row, Number(row.Viewers7d)))});
            const sameDay = airings.filter(row => !Number(row.Viewers7d));
            if (sameDay.length) {
                series.push({id: 'tv0', label: 'tv-lähetys, vain saman päivän luku', color: SOURCE_COLORS.tv, kind: 'dots', hollow: true,
                    points: sameDay.map(row => airingPoint(row, Number(row.ViewersSameDay)))});
            }
        }
        addPanel(totaltv.length ? 'Total TV' : 'Tv-lähetykset', totaltv.length ? 'tv ja verkko yhteensä, 14 päivää' : 'kaikki 3+', series, phone ? 210 : 250);
    }

    // ---- Online, on its own scale
    const onlineAll = title.online.filter(row => row.Demo === demo);
    if (onlineAll.length) {
        const has = period => onlineAll.some(row => row.Period === period);
        if (!has(titleState.window)) titleState.window = has('14D') ? '14D' : '90D';
        const rows = byDateBest(onlineAll.filter(row => row.Period === titleState.window));
        const medians = listMedians(history, 'online', titleState.window, demo, benchmark.scope);
        const medianOn = new Map(medians.map(item => [item.date, item]));
        const series = [
            {id: 'online', label: title.name, color: SOURCE_COLORS.online, kind: 'line', gapDays: 2,
                points: rows.map(row => {
                    const window = rowWindow(row);
                    const episode = ruutuEpisode(row.Program);
                    return {t: parseIso(window.end).getTime(), y: Number(row.Viewers),
                        lines: [againstMedian('online', Number(row.Viewers), medianOn.get(row.Date)),
                            `${row.Rank}. yhteisellä listalla, ${row.ServiceRank}. ${genitive(row.Service)} listalla`,
                            `ajanjakso ${windowText(window.start, window.end)}`, row.Episode || (episode ? episodeLabel(episode) : '')].filter(Boolean)};
                })},
            medianSeries('online', medians, new Set(rows.map(row => row.Date))),
        ];
        const windowControl = segmented([['14D', '14 päivää', has('14D') ? null : 'Ei 14 päivän listoilla'], ['90D', '90 päivää', has('90D') ? null : 'Ei 90 päivän listoilla']],
            titleState.window, value => { titleState.window = value; redraw(); }, 'Online-listan ajanjakso');
        const services = [...new Set(rows.map(row => row.Service))].join(', ');
        addPanel('Online', `${services} · ${titleState.window === '14D' ? '14' : '90'} päivää · oma asteikko`, series, phone ? 170 : 190, windowControl);
    }

    const notes = [];
    if (demo !== '3+' && airings.length) notes.push('Tv-lähetykset mitataan vain kaikista katsojista (3+).');
    if (range.last && parseIso(range.last).getTime() < range.to - 30 * DAY_MS) notes.push(`Ohjelma oli viimeksi listoilla ${finnishDate(range.last)}.`);
    if (!totaltv.length && !onlineAll.length && !showAirings) notes.push('Tälle kohderyhmälle ei ole lukuja.');
    if (notes.length) section.appendChild(el('p', 'chart-note', notes.join(' ')));
    return {section, draws};
}

// ---------------------------------------------------------------- Yleisön ikä: Total TV and Online side by side

function renderAges(title, history, benchmark, range, redraw) {
    if (!title.totaltv.length && !title.online.length) return null;
    const sources = [['totaltv', '14D', 'Total TV', 'tv ja verkko yhteensä, 14 päivää'],
        ['online', titleState.window, 'Online', `${titleState.window === '14D' ? '14' : '90'} päivää`]];
    const refColor = cssVar('--ref');
    const panels = sources.map(([source, period, name, small]) => {
        const splits = listSplits(history, source, period, benchmark.scope);
        const own = [];
        splits.forEach(item => {
            const show = ownShow(listComparison(history, source, period, item.date), title.key);
            if (!show || show.split === null) return;
            own.push({item, show});
        });
        const t = item => parseIso(item.end).getTime();
        const series = [
            {id: 'split', label: title.name, color: AGE_COLORS['Alle 45'], kind: 'line', width: 3, gapDays: 2,
                points: own.map(({item, show}) => ({t: t(item), y: show.split, lines: [
                    `${pointsText(show.split - item.median)} ${medianLabel(benchmark, source)}sta (${percent(item.median)})`,
                    `alle 45: ${'Alle 45' in show.derived ? '≈' : ''}${fullNumber(show.values['Alle 45'])}, 45+: ${'45+' in show.derived ? '≈' : ''}${fullNumber(show.values['45+'])}`,
                    show.splitApprox ? 'likimääräinen: toinen luku laskettu tai eri jaksot' : '',
                ].filter(Boolean)}))},
            {id: 'median', label: capitalize(medianLabel(benchmark, source)), color: refColor, kind: 'line', dash: true,
                reference: true, endLabel: 'mediaani', gapDays: 2,
                points: own.map(({item}) => ({t: t(item), y: item.median, lines: [`${item.n} ohjelmaa, joilla luvut kummastakin ikäryhmästä`]}))},
            {id: 'band', label: 'puolet listan ohjelmista', color: cssVar('--list-band'), kind: 'band', gapDays: 2,
                points: own.map(({item}) => ({t: t(item), y: item.q3, lo: item.q1}))},
            {id: 'population', label: 'väestö', color: cssVar('--ink-2'), kind: 'line', dash: 'dots', reference: true, endLabel: 'väestö', gapDays: 2,
                points: own.map(({item}) => ({t: t(item), y: populationShare(listsOf(history, source, period).get(item.date) || [])}))
                    .filter(point => point.y !== null)},
        ];
        const latest = own[own.length - 1];
        const latestText = latest ? ` · uusin ${latest.show.splitApprox ? '≈' : ''}${percent(latest.show.split)}, ${medianLabel(benchmark, source)} ${percent(latest.item.median)}` : '';
        return {name, small: `${small}${latestText}`, series, first: own.length ? Math.min(...own.map(({item}) => t(item))) : null};
    });
    const firsts = panels.map(panel => panel.first).filter(value => value !== null && value <= range.to);
    const section = card('Yleisön ikä', 'Alle 45-vuotiaiden osuus ohjelman katsojista, alle 45 ÷ (alle 45 + 45+). Harmaalle alueelle osuu puolet listan ohjelmista (keskimmäinen puolikas), katkoviiva on listan mediaani ja pisteviiva alle 45-vuotiaiden osuus väestöstä.');
    if (!firsts.length) {
        section.appendChild(el('p', 'chart-note', 'Ohjelma ei ole ollut ikäryhmien listoilla tällä aikavälillä. Ikäryhmät kerätään Online-listoista 7.10.2026 ja Total TV -listoista 24.11.2026 alkaen.'));
        return {section, draws: []};
    }
    // The age lists are recent, so the panels start where the programme's own figures start
    const to = range.to;
    const from = Math.min(Math.max(range.from, Math.min(...firsts) - 5 * DAY_MS), to - 28 * DAY_MS);
    const pair = el('div', 'panel-pair');
    const draws = [];
    panels.forEach(panel => {
        const box = el('div', 'panel');
        const heading = el('h3', 'panel-title', panel.name);
        heading.append(' ', el('small', null, panel.small));
        const head = el('div', 'panel-head');
        head.appendChild(heading);
        const chart = el('div', 'chart-box');
        box.append(head, chart);
        pair.appendChild(box);
        draws.push(() => renderTimeChart(chart, panel.series, {from, to, height: 200, yMax: 1, yStep: 0.25,
            tickFormat: percent, valueFormat: percent, legend: false,
            describe: `${title.name}: alle 45-vuotiaiden osuus katsojista, ${panel.name}`,
            emptyText: `Ohjelma ei ole ollut ${panel.name}-listojen ikäryhmissä tällä aikavälillä.`}));
    });
    section.appendChild(pair);
    const key = el('div', 'standing-key');
    key.setAttribute('aria-hidden', 'true');
    [[swatch('key-line', AGE_COLORS['Alle 45']), title.name], [swatch('key-band', cssVar('--list-band')), 'puolet listan ohjelmista'],
        [swatch('key-dash', refColor), 'listan mediaani'], [swatch('key-dots', cssVar('--ink-2')), 'väestö']].forEach(([mark, text]) => {
        const item = el('span');
        item.append(mark, text);
        key.appendChild(item);
    });
    section.appendChild(key);
    return {section, draws};
}

// ---------------------------------------------------------------- airings, episodes, all rows

function renderAirings(title, airings) {
    const section = card('Tv-lähetykset', 'Lähetykset Finnpanelin viikkolistoilla (kanavien top 20, kaikkien kanavien top 100 ja top 50), kaikki katsojat (3+). Samana päivänä on lähetyspäivän katsojamäärä; 7 vrk -luvussa on mukana viikon aikana tallenteelta katsotut, ja se julkaistaan myöhemmin.');
    // The name column only when the lists name the programme differently
    const renamed = airings.some(row => seriesName(row.Program) !== title.name);
    const columns = [['Viikko'], ['Päivä'], ['Klo'], ['Kanava'], ...(renamed ? [['Nimi listalla']] : []),
        ['Samana päivänä', 'num'], ['7 vrk', 'num'], ['Tavoittavuus', 'num'], ['Sija kanavalla', 'num']];
    // A 7-day figure comes out about a week after the airing; older airings without one only made the same-day list
    const newestAiring = airings[airings.length - 1].Date;
    const sevenDays = row => (Number(row.Viewers7d) ? fullNumber(row.Viewers7d) : row.Date >= addDays(newestAiring, -10) ? 'tulossa' : '–');
    section.appendChild(table(columns, [...airings].reverse().map(row => [
        `${row.Week}/${row.Year}`, `${WEEKDAY_NAMES[row.Weekday] || row.Weekday} ${finnishDate(row.Date)}`, row.Time, row.Channel,
        ...(renamed ? [row.Program] : []),
        num(row.ViewersSameDay), sevenDays(row), num(row.Reach), row.ChannelRank ? `${row.ChannelRank}.` : '–',
    ]), 'airings', 8));
    return section;
}

// One row per episode named on a list: its best Total TV and Online (14 days) figure, all viewers
function episodeRows(title) {
    const episodes = new Map();
    const add = (episode, column, row) => {
        if (!episode) return;
        const id = String(episode).toLocaleLowerCase('fi').replace(/\s+/g, ' ').slice(0, 40).trim();
        const item = episodes.get(id) || {episode, totaltv: 0, online: 0, first: row.Date, last: row.Date};
        if (Number(row.Viewers) > item[column]) {
            item[column] = Number(row.Viewers);
            item[`${column}Date`] = row.Date;
        }
        if (row.Date < item.first) item.first = row.Date;
        if (row.Date > item.last) item.last = row.Date;
        episodes.set(id, item);
    };
    title.totaltv.filter(row => row.Demo === '3+').forEach(row => {
        const parsed = ruutuEpisode(row.Program);
        add(row.Episode || (parsed ? episodeLabel(parsed) : ''), 'totaltv', row);
    });
    title.online.filter(row => row.Demo === '3+' && row.Period === '14D').forEach(row => {
        const parsed = ruutuEpisode(row.Program);
        add(row.Episode || (parsed ? episodeLabel(parsed) : ''), 'online', row);
    });
    return [...episodes.values()].sort((a, b) => (b.totaltv || b.online) - (a.totaltv || a.online));
}

// columns: [[label, className]]; rows: arrays of cells
function table(columns, rows, id, limit) {
    const wrap = el('div', 'table-wrap');
    const tableEl = el('table', 'data-table');
    const head = el('thead');
    const headRow = el('tr');
    columns.forEach(([label, className]) => headRow.appendChild(el('th', className || null, label)));
    head.appendChild(headRow);
    const body = el('tbody');
    const showAll = titleState.showAll[id];
    (showAll ? rows : rows.slice(0, limit)).forEach(cells => {
        const tr = el('tr');
        cells.forEach((cell, index) => {
            const td = el('td', columns[index][1] || null);
            td.append(cell);
            tr.appendChild(td);
        });
        body.appendChild(tr);
    });
    tableEl.append(head, body);
    wrap.appendChild(tableEl);
    const box = el('div');
    box.appendChild(wrap);
    if (rows.length > limit) {
        const more = el('button', 'show-all', showAll ? `Näytä ${limit} ensimmäistä` : `Näytä kaikki ${rows.length} riviä`);
        more.type = 'button';
        more.addEventListener('click', () => {
            titleState.showAll[id] = !showAll;
            box.replaceWith(table(columns, rows, id, limit));
        });
        box.appendChild(more);
    }
    return box;
}

function renderDataCard(title) {
    const section = el('details', 'data-details');
    const summary = el('summary');
    summary.append(el('h2', null, 'Kaikki luvut'),
        el('span', null, `Total TV ${title.totaltv.length} riviä · Online ${title.online.length} riviä · tv-lähetykset ${title.tv.length}`));
    section.appendChild(summary);
    const tools = el('div', 'data-tools');
    const tabs = [['totaltv', `Total TV (${title.totaltv.length})`], ['online', `Online (${title.online.length})`]];
    const download = el('button', 'secondary-btn', 'Lataa kaikki Exceliin');
    download.type = 'button';
    download.addEventListener('click', () => downloadSheets(`${title.name.replace(/[\\/:*?"<>|]/g, '')}_Finnpanel.xlsx`, [
        {name: 'Total TV', rows: title.totaltv.map(({Service, Period, ...row}) => row)},
        {name: 'Online', rows: title.online},
        {name: 'Tv-lähetykset', rows: title.tv},
    ]));
    const body = el('div');
    const draw = () => {
        body.innerHTML = '';
        if (titleState.dataTab === 'totaltv') {
            body.appendChild(table([['Lista'], ['Ajanjakso'], ['Kohderyhmä'], ['Sija', 'num'], ['Kanavan sija'], ['Jakso'], ['Katsojia', 'num']],
                [...title.totaltv].sort((a, b) => b.Date.localeCompare(a.Date) || demoSortKey(a.Demo) - demoSortKey(b.Demo))
                    .map(row => [finnishDate(row.Date), windowText(row.PeriodStart, row.PeriodEnd), DEMO_SHORT[row.Demo] || row.Demo, `${row.Rank}.`,
                        `${row.GroupRank}. ${row.Group}`, row.Episode || '–', num(row.Viewers)]),
                'data-totaltv', 30));
        } else {
            body.appendChild(table([['Lista'], ['Ajanjakso'], ['Kohderyhmä'], ['Sija', 'num'], ['Palvelun sija'], ['Jakso'], ['Katsojia', 'num']],
                [...title.online].sort((a, b) => b.Date.localeCompare(a.Date) || a.Period.localeCompare(b.Period) || demoSortKey(a.Demo) - demoSortKey(b.Demo))
                    .map(row => {
                        const window = rowWindow(row);
                        const parsed = ruutuEpisode(row.Program);
                        return [finnishDate(row.Date), `${row.Period === '14D' ? '14' : '90'} pv, ${windowText(window.start, window.end)}`, DEMO_SHORT[row.Demo] || row.Demo,
                            `${row.Rank}.`, `${row.ServiceRank}. ${row.Service}`, row.Episode || (parsed ? episodeLabel(parsed) : '–'), num(row.Viewers)];
                    }),
                'data-online', 30));
        }
    };
    const tabBar = segmented(tabs, titleState.dataTab, value => {
        titleState.dataTab = value;
        tabBar.querySelectorAll('button').forEach((button, index) => button.setAttribute('aria-pressed', String(tabs[index][0] === value)));
        draw();
    }, 'Lähde');
    tools.append(tabBar, download);
    section.append(tools, body);
    draw();
    return section;
}

// Where the figures come from and since when, at the foot of the page
function renderCoverage(title, history, airings) {
    const box = el('section', 'coverage-note');
    box.setAttribute('aria-label', 'Tietojen kattavuus');
    const onlineDates = [...new Set(title.online.filter(row => row.Period === '14D').map(row => row.Date))].sort();
    const totaltvDates = [...new Set(title.totaltv.map(row => row.Date))].sort();
    const weeks = history.manifest.tv.weeks || [];
    const line = (label, text) => {
        const p = el('p');
        p.append(el('strong', null, `${label}: `), text);
        box.appendChild(p);
    };
    line('Total TV', `listat kerätty ${finnishDate(history.listDates.totaltv[0])} alkaen; ohjelma ${totaltvDates.length ? `${totaltvDates.length} päivän listalla` : 'ei ole ollut listalla'}.`);
    line('Online', `listat kerätty ${finnishDate(history.listDates.online[0])} alkaen, kohderyhmät 7.10.2026 alkaen; ohjelma ${onlineDates.length
        ? `${onlineDates.length} päivän listalla (14 pv), ${finnishDate(onlineDates[0])}–${finnishDate(onlineDates[onlineDates.length - 1])}` : 'ei ole ollut 14 päivän listalla'}.`);
    line('Tv-lähetykset', `viikkolistat kerätty${weeks.length ? ` viikosta ${Number(weeks[0].slice(-2))}/${weeks[0].slice(0, 4)}` : ''} alkaen; ohjelmalla ${airings.length} lähetystä listoilla.`);
    return box;
}
