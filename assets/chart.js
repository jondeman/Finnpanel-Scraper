// Time-series chart in SVG. One y-axis (viewers). Lines for daily list figures, broken where a
// programme drops out of a list rather than bridged; dots for single broadcasts. A crosshair snaps
// to the nearest date and one tooltip lists every series there. Every value is also in the
// title page's tables, so the tooltip never gates anything.
const SVG_NS = 'http://www.w3.org/2000/svg';
const DAY_MS = 86400000;

function svg(tag, attributes = {}) {
    const node = document.createElementNS(SVG_NS, tag);
    Object.entries(attributes).forEach(([name, value]) => node.setAttribute(name, value));
    return node;
}

function niceStep(max, count) {
    const raw = max / count;
    const power = 10 ** Math.floor(Math.log10(raw));
    return [1, 2, 2.5, 5, 10].map(multiple => multiple * power).find(step => step >= raw);
}

const MONTHS = ['tammi', 'helmi', 'maalis', 'huhti', 'touko', 'kesä', 'heinä', 'elo', 'syys', 'loka', 'marras', 'joulu'];

function timeTicks(from, to, width) {
    const days = (to - from) / DAY_MS;
    const ticks = [];
    if (days > 75) {
        // A divisor of 12, so ticks fall on the same months every year and stay evenly spaced
        const needed = (days / 30) / Math.max(2, width / 90);
        const monthsPerTick = [1, 2, 3, 6, 12].find(step => step >= needed) || 12;
        const date = new Date(from);
        date.setDate(1);
        date.setMonth(date.getMonth() + 1);
        while (date <= to) {
            if (date.getMonth() % monthsPerTick === 0) {
                const label = date.getMonth() === 0 || ticks.length === 0
                    ? `${MONTHS[date.getMonth()]} ${date.getFullYear()}` : MONTHS[date.getMonth()];
                ticks.push({t: date.getTime(), label});
            }
            date.setMonth(date.getMonth() + 1);
        }
    } else {
        const step = [1, 2, 7, 14].find(candidate => days / candidate <= Math.max(2, width / 100)) || 28;
        const date = new Date(from);
        if (step >= 7) date.setDate(date.getDate() + ((8 - date.getDay()) % 7)); // Mondays
        while (date <= to) {
            ticks.push({t: date.getTime(), label: `${date.getDate()}.${date.getMonth() + 1}.`});
            date.setDate(date.getDate() + step);
        }
    }
    return ticks;
}

// Splits a line's points into runs wherever the programme was out of the list for more than gapDays
function pointRuns(points, gapDays) {
    const runs = [];
    points.forEach(point => {
        const run = runs[runs.length - 1];
        if (run && point.t - run[run.length - 1].t <= (gapDays || 2) * DAY_MS) {
            run.push(point);
        } else {
            runs.push([point]);
        }
    });
    return runs;
}

function legendSwatch(item) {
    const kind = item.kind === 'dots' ? `key-dot${item.hollow ? ' hollow' : ''}` : item.kind === 'band' ? 'key-band'
        : item.dash === 'dots' ? 'key-dots' : item.dash ? 'key-dash' : 'key-line';
    const swatch = el('i', kind);
    swatch.style.setProperty('--c', item.color);
    return swatch;
}

const DASHES = {true: '4 3', dots: '1.5 3'};

/**
 * series: [{id, label, color, kind: 'line'|'dots'|'band', gapDays, dash (true | 'dots'), width, hollow,
 *           reference, endLabel, points: [{t, y, lo (band), lines: [string]}]}]
 *   A band is the area between lo and y. A reference line (a list median, the population) is thin
 *   and grey; its end label is `endLabel` and the value, and its tooltip row is left out where it
 *   has no figure. Hollow dots are airings with only the same-day figure.
 * options: {from, to (ms), height, emptyText, describe (accessible summary), yMax and yStep (a fixed
 *           axis, e.g. 0-100 % for shares), legend (false: no legend),
 *           tickFormat (axis and end labels; default compact), valueFormat (tooltip; default fullNumber)}
 */
function renderTimeChart(container, series, options = {}) {
    container.innerHTML = '';
    container.classList.add('tchart');
    const tickFormat = options.tickFormat || compact;
    const valueFormat = options.valueFormat || fullNumber;
    const visible = series.map(item => ({
        ...item,
        points: item.points
            .filter(point => point.t >= options.from && point.t <= options.to && point.y !== null && point.y !== undefined)
            .sort((a, b) => a.t - b.t),
    }));

    const legend = el('div', 'tchart-legend');
    if (options.legend === false) legend.hidden = true;
    visible.forEach(item => {
        const entry = el('span', 'tchart-key');
        entry.append(legendSwatch(item), document.createTextNode(item.label));
        if (!item.points.length) {
            entry.classList.add('empty');
            entry.title = 'Ei lukuja tällä aikavälillä';
        }
        legend.appendChild(entry);
    });
    container.appendChild(legend);

    const all = visible.flatMap(item => item.points);
    if (!all.length) {
        container.appendChild(el('p', 'tchart-empty', options.emptyText || 'Ei lukuja tällä aikavälillä.'));
        return;
    }

    const width = Math.max(300, container.clientWidth || 600);
    const height = options.height || 280;
    // Fixed margins, so panels stacked on one page line up on the same dates
    const margin = {top: 12, right: width < 480 ? 60 : 96, bottom: 26, left: width < 480 ? 44 : 56};
    const plotWidth = width - margin.left - margin.right;
    const plotHeight = height - margin.top - margin.bottom;
    const from = options.from;
    const to = Math.max(options.to, from + DAY_MS);
    const maxY = Math.max(...all.map(point => point.y));
    const yStep = options.yStep || niceStep(maxY * 1.05 || 1, 4);
    const yMax = options.yMax || Math.ceil((maxY * 1.05 || 1) / yStep) * yStep;
    const x = t => margin.left + ((t - from) / (to - from)) * plotWidth;
    const y = value => margin.top + plotHeight - (value / yMax) * plotHeight;

    const root = svg('svg', {width, height, viewBox: `0 0 ${width} ${height}`, role: 'img'});
    root.setAttribute('aria-label', options.describe || visible.map(item => item.label).join(', '));
    const grid = svg('g', {class: 'tchart-grid'});
    for (let value = 0; value <= yMax + yStep / 2; value += yStep) {
        grid.appendChild(svg('line', {x1: margin.left, x2: width - margin.right, y1: y(value), y2: y(value)}));
        const label = svg('text', {x: margin.left - 8, y: y(value) + 4, 'text-anchor': 'end', class: 'tchart-tick'});
        label.textContent = tickFormat(value);
        grid.appendChild(label);
    }
    timeTicks(new Date(from), new Date(to), plotWidth).forEach(tick => {
        const label = svg('text', {x: x(tick.t), y: height - 6, 'text-anchor': 'middle', class: 'tchart-tick'});
        label.textContent = tick.label;
        grid.appendChild(label);
    });
    grid.appendChild(svg('line', {
        x1: margin.left, x2: width - margin.right, y1: y(0), y2: y(0), class: 'tchart-baseline',
    }));
    root.appendChild(grid);

    const endLabels = [];
    const pathOf = run => run.map((point, index) => `${index ? 'L' : 'M'}${x(point.t).toFixed(1)},${y(point.y).toFixed(1)}`).join('');
    // Bands go under everything; the legend and tooltip keep the order given
    [...visible].sort((a, b) => (b.kind === 'band') - (a.kind === 'band')).forEach(item => {
        const group = svg('g');
        if (!item.points.length) return;
        if (item.kind === 'band') {
            // The area between lo and y, a wash under the lines
            pointRuns(item.points, item.gapDays).forEach(run => {
                const top = pathOf(run);
                const bottom = [...run].reverse().map(point => `L${x(point.t).toFixed(1)},${y(point.lo).toFixed(1)}`).join('');
                const d = run.length === 1
                    ? `M${x(run[0].t) - 2},${y(run[0].y)}L${x(run[0].t) + 2},${y(run[0].y)}L${x(run[0].t) + 2},${y(run[0].lo)}L${x(run[0].t) - 2},${y(run[0].lo)}Z`
                    : `${top}${bottom}Z`;
                group.appendChild(svg('path', {d, fill: item.color, class: 'tchart-band'}));
            });
        } else if (item.kind === 'line') {
            pointRuns(item.points, item.gapDays).forEach(run => {
                if (run.length === 1) {
                    group.appendChild(svg('circle', {cx: x(run[0].t), cy: y(run[0].y), r: item.reference ? 2 : 3.5, fill: item.color}));
                } else {
                    const attributes = {d: pathOf(run), fill: 'none', stroke: item.color,
                        'stroke-width': item.width || (item.reference ? 1.5 : 2.5),
                        'stroke-linejoin': 'round', 'stroke-linecap': item.dash ? 'butt' : 'round'};
                    if (item.dash) attributes['stroke-dasharray'] = DASHES[item.dash];
                    group.appendChild(svg('path', attributes));
                }
            });
            const last = item.points[item.points.length - 1];
            if (!item.reference) {
                endLabels.push({x: x(last.t), y: y(last.y), text: tickFormat(last.y)});
            } else if (item.endLabel) {
                // A narrow chart has room for the value only; the legend names the line
                endLabels.push({x: x(last.t), y: y(last.y), reference: true,
                    text: width < 480 ? tickFormat(last.y) : `${item.endLabel} ${tickFormat(last.y)}`});
            }
        } else {
            item.points.forEach(point => {
                const dot = svg('circle', {cx: x(point.t), cy: y(point.y), r: 4, fill: item.hollow ? '#fff' : item.color,
                    class: 'tchart-dot'});
                if (item.hollow) Object.assign(dot.style, {stroke: item.color, strokeWidth: '2'});
                group.appendChild(dot);
            });
        }
        root.appendChild(group);
    });

    // Value at each line's end. The programme's own lines are placed first, references after them;
    // a label that would collide moves a line away from the one in its way, and only if there is
    // no room either way is it left to the tooltip.
    const placed = [];
    const clash = (y, x) => placed.find(other => Math.abs(other.y - y) < 14 && Math.abs(other.x - x) < 90);
    const inside = y => y >= margin.top - 2 && y <= margin.top + plotHeight + 6;
    endLabels.sort((a, b) => (a.reference === true) - (b.reference === true) || a.y - b.y).forEach(label => {
        const other = clash(label.y, label.x);
        if (other) {
            const away = label.y >= other.y ? 1 : -1;
            const y = [other.y + 14 * away, other.y - 14 * away].find(candidate => inside(candidate) && !clash(candidate, label.x));
            if (y === undefined) return;
            label = {...label, y};
        }
        placed.push(label);
        const text = svg('text', {x: label.x + 7, y: label.y + 4, class: label.reference ? 'tchart-end ref' : 'tchart-end'});
        text.textContent = label.text;
        root.appendChild(text);
    });

    // Crosshair: snaps to the nearest date that has any figure
    const times = [...new Set(all.map(point => point.t))].sort((a, b) => a - b);
    const crosshair = svg('line', {y1: margin.top, y2: margin.top + plotHeight, class: 'tchart-crosshair', visibility: 'hidden'});
    const focusDots = svg('g');
    root.append(crosshair, focusDots);
    const overlay = svg('rect', {x: margin.left, y: 0, width: plotWidth + 8, height, fill: 'transparent'});
    root.appendChild(overlay);
    container.appendChild(root);

    const tooltip = el('div', 'tchart-tip');
    tooltip.hidden = true;
    container.appendChild(tooltip);
    container.tabIndex = 0;
    let current = -1;

    function show(index) {
        current = Math.max(0, Math.min(times.length - 1, index));
        const t = times[current];
        crosshair.setAttribute('x1', x(t));
        crosshair.setAttribute('x2', x(t));
        crosshair.setAttribute('visibility', 'visible');
        focusDots.innerHTML = '';
        tooltip.innerHTML = '';
        const date = new Date(t);
        tooltip.appendChild(el('div', 'tip-date', `${WEEKDAYS_FI[date.getDay()]} ${date.getDate()}.${date.getMonth() + 1}.${date.getFullYear()}`));
        visible.forEach(item => {
            const here = item.points.filter(point => point.t === t);
            const row = el('div', 'tip-row');
            const key = legendSwatch(item);
            if (!here.length) {
                // Airings are on single days, and a reference has nothing to say where it has no figure
                if (item.kind === 'dots' || item.kind === 'band' || item.reference) return;
                row.append(key, el('span', 'tip-missing', `${item.label}: ei listalla`));
                tooltip.appendChild(row);
                return;
            }
            here.forEach(point => {
                const line = el('div', item.reference || item.kind === 'band' ? 'tip-row tip-ref' : 'tip-row');
                const keyCopy = key.cloneNode();
                const body = el('span');
                if (item.kind === 'band') {
                    body.append(el('strong', null, `${valueFormat(point.lo)}–${valueFormat(point.y)}`), document.createTextNode(` ${item.label}`));
                    line.append(keyCopy, body);
                    tooltip.appendChild(line);
                    return;
                }
                const focus = svg('circle', {cx: x(t), cy: y(point.y), r: item.reference ? 3 : 5,
                    fill: item.hollow ? '#fff' : item.color, class: 'tchart-dot'});
                if (item.hollow) Object.assign(focus.style, {stroke: item.color, strokeWidth: '2'});
                focusDots.appendChild(focus);
                body.append(el('strong', null, valueFormat(point.y)), document.createTextNode(` ${item.label}`));
                (point.lines || []).forEach(text => body.appendChild(el('span', 'tip-sub', text)));
                line.append(keyCopy, body);
                tooltip.appendChild(line);
            });
        });
        tooltip.hidden = false;
        const left = x(t) + 14;
        tooltip.style.left = `${left + tooltip.offsetWidth > width ? x(t) - tooltip.offsetWidth - 14 : left}px`;
        tooltip.style.top = `${margin.top + legend.offsetHeight}px`;
    }

    function hide() {
        crosshair.setAttribute('visibility', 'hidden');
        focusDots.innerHTML = '';
        tooltip.hidden = true;
    }

    function nearest(clientX) {
        const box = root.getBoundingClientRect();
        const t = from + ((clientX - box.left - margin.left) / plotWidth) * (to - from);
        let low = 0;
        let high = times.length - 1;
        while (low < high) {
            const mid = (low + high) >> 1;
            if (times[mid] < t) low = mid + 1; else high = mid;
        }
        return low > 0 && t - times[low - 1] < times[low] - t ? low - 1 : low;
    }

    overlay.addEventListener('pointermove', event => show(nearest(event.clientX)));
    overlay.addEventListener('pointerleave', hide);
    container.addEventListener('keydown', event => {
        if (event.key === 'ArrowRight' || event.key === 'ArrowLeft') {
            event.preventDefault();
            show(current < 0 ? times.length - 1 : current + (event.key === 'ArrowRight' ? 1 : -1));
        } else if (event.key === 'Escape') {
            hide();
        }
    });
    container.addEventListener('blur', hide);
}

const WEEKDAYS_FI = ['su', 'ma', 'ti', 'ke', 'to', 'pe', 'la'];
