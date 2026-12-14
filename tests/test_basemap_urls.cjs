const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const source = fs.readFileSync(path.join(__dirname, '../components/map/maplibre_tiles.js'), 'utf8');
const osm = 'https://tile.openstreetmap.org/{z}/{x}/{y}.png';

function dashboard(token) {
    const container = { getAttribute: () => token };
    let tiles;
    class Map {
        constructor(options) { tiles = Array.from(options.style.sources['basemap-source'].tiles); }
        on() {}
        getSource() { return { setTiles(value) { tiles = Array.from(value); } }; }
    }
    const context = {
        window: {},
        document: {
            body: {},
            getElementById: (id) => id === 'maplibre-container' ? container : null,
            addEventListener() {},
        },
        maplibregl: { Map },
        MutationObserver: class { observe() {} },
        setInterval() {},
        setTimeout() {},
        clearInterval() {},
        console,
    };
    vm.runInNewContext(source, context);
    context.initMaplibre();
    context.window._aots_maplibre_ready = true;
    return { context, get tiles() { return tiles; } };
}

const fallback = dashboard('');
assert.deepEqual(fallback.tiles, [osm]);
fallback.context.swapMaplibreBasemap('OpenStreetMap');
assert.deepEqual(fallback.tiles, [osm]);
fallback.context.swapMaplibreBasemap('Mapbox Dark');
assert.deepEqual(fallback.tiles, [osm]);

const mapbox = dashboard('fixture-token');
assert.match(mapbox.tiles[0], /^https:\/\/api\.mapbox\.com\/styles\/v1\/mapbox\/light-v11\//);
mapbox.context.swapMaplibreBasemap('Mapbox Dark');
assert.match(mapbox.tiles[0], /^https:\/\/api\.mapbox\.com\/styles\/v1\/mapbox\/dark-v11\//);
console.log('Basemap fallback and Mapbox selection passed.');
