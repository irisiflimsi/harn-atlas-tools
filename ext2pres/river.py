#!/usr/bin/python
"""
Creates some default heights.
"""
import logging
import json
import inspect
import numbers
from math import sqrt
import numpy
from ext2pres import sql, read_geotiff, write_geotiff, get_rastered, geo_delta
from ext2pres import TILE_NET_SIZE, TILE_GROSS_SIZE, SCALE, Dir, neighbor_id

EPS = 1e-7 # 1cm
LOGGER = logging.getLogger(__name__)

def get_scale_points(lb_a, ru_a):
    """Get string scale."""
    lb_geo_a = [int(lb_a[0]), int(lb_a[1])]
    ru_geo_a = [int(ru_a[0]), int(ru_a[1])]
    scale = "atlas"
    if len(lb_a) > 2:
        lb_geo_a[0] += int(lb_a[2]) / SCALE
        lb_geo_a[1] += int(lb_a[3]) / SCALE
        ru_geo_a[0] += int(ru_a[2]) / SCALE
        ru_geo_a[1] += int(ru_a[3]) / SCALE
        scale = "domain"
    if len(lb_a) > 4:
        lb_geo_a[0] += int(lb_a[4]) / SCALE / SCALE
        lb_geo_a[1] += int(lb_a[5]) / SCALE / SCALE
        ru_geo_a[0] += int(ru_a[4]) / SCALE / SCALE
        ru_geo_a[1] += int(ru_a[5]) / SCALE / SCALE
        scale = "local"
    return (scale, lb_geo_a, ru_geo_a)

def set_cache_elevation(raster_id, ras_xy, val, raster_cache, mod_cache):
    """Set elevation at coordinates."""
    if val > raster_cache[raster_id][ras_xy[1]][ras_xy[0]]:
        return
    raster_cache[raster_id][ras_xy[1]][ras_xy[0]] = val
    if raster_id not in mod_cache:
        mod_cache.add(raster_id)
        LOGGER.info("Modify %s: %s %s", raster_id, ras_xy[0], ras_xy[1])
    if ras_xy[0] == 0:
        left = neighbor_id(Dir.LEFT, raster_id)
        if left not in mod_cache:
            mod_cache.add(left)
            LOGGER.info("Modify as left %s", left)
            raster_cache[left] = read_geotiff(left, 1)
        raster_cache[left][ras_xy[1]][TILE_NET_SIZE] = val
    if ras_xy[1] == 0:
        down = neighbor_id(Dir.DOWN, raster_id)
        if down not in mod_cache:
            mod_cache.add(down)
            LOGGER.info("Modify as down %s", down)
            raster_cache[down] = read_geotiff(down, 1)
        raster_cache[down][TILE_NET_SIZE][ras_xy[0]] = val
    if ras_xy[0] == TILE_NET_SIZE:
        right = neighbor_id(Dir.RIGHT, raster_id)
        if right not in mod_cache:
            mod_cache.add(right)
            LOGGER.info("Modify as right %s", right)
            raster_cache[right] = read_geotiff(right, 1)
        raster_cache[right][ras_xy[1]][0] = val
    if ras_xy[1] == TILE_NET_SIZE:
        top = neighbor_id(Dir.TOP, raster_id)
        if top not in mod_cache:
            mod_cache.add(top)
            LOGGER.info("Modify as top %s", top)
            raster_cache[top] = read_geotiff(top, 1)
        raster_cache[top][0][ras_xy[0]] = val

def get_cache_elevation(geo_x, geo_y, scale, raster_cache):
    """Get elevation at coordinates."""
    height = -13200
    geo_x = (geo_x + 180) % 360 - 180
    pts = get_rastered(geo_x, geo_y)
    if scale == "local":
        raster_id = ".".join([str(p) for p in pts[0:6]])
        ras_xy = (pts[6], pts[7])
        if raster_id not in raster_cache:
            LOGGER.info("need %s", raster_id)
            raster_cache[raster_id] = read_geotiff(raster_id, 1)
        raster = raster_cache[raster_id]
    if scale == "domain":
        raster_id = ".".join([str(p) for p in pts[0:4]])
        ras_xy = int(pts[4] * SCALE + pts[6] / SCALE), int(pts[5] * SCALE + pts[7] / SCALE)
        if raster_id not in raster_cache:
            LOGGER.info("need %s %s", scale, raster_id)
            raster_cache[raster_id] = read_geotiff(raster_id, 1)
        raster = raster_cache[raster_id]
    if scale == "atlas":
        raster_id = ".".join([str(p) for p in pts[0:2]])
        ras_xy = int(pts[2] * SCALE + pts[4]), int(pts[3] * SCALE + pts[5])
        if raster_id not in raster_cache:
            LOGGER.info("need %s %s", scale, raster_id)
            raster_cache[raster_id] = read_geotiff(raster_id, 1)
        raster = raster_cache[raster_id]
    if raster is None:
        LOGGER.error("Raster %s not found. Assume under water.", raster_id)
        return (raster_id, [[height]], [0, 0])
    return (raster_id, raster, ras_xy)

def rivers_width(level, lines):
    """Determine river width in meters."""
    LOGGER.info("Determine river/lake width level %s", level)
    # Lake "length" is estimated as twice bounding radius
    sql(f"""
      SELECT t1.id, type, ARRAY_AGG(dist) FROM {lines} AS t1, LATERAL (
        SELECT ST_Distance((pts).geom, LAG((pts).geom) OVER (ORDER BY (pts).path)) AS dist FROM (
          SELECT ST_DumpPoints(wkb_geometry) AS pts FROM {lines} WHERE id = t1.id
        )
      )
      WHERE type = 'River/{level}/Mouth:end'
      GROUP BY id
      UNION
      SELECT id, type, ARRAY[0, 2 * (ST_MinimumBoundingRadius(wkb_geometry)).radius]
      FROM {lines} WHERE type = 'Lake/{level}'
    """)
    for river in sql():
        dists = river[2][1:]
        width = [0] * (len(dists) + 1)
        iwidth = [0] * (len(dists) + 1)
        sql(f"""
          SELECT svgid FROM {lines} WHERE id = {river[0]}
        """)
        sql_str = sql()[0][0]
        influxa = sql_str.split(";")[1:] if sql_str is not None and len(sql_str) > 0 else []
        for influx in influxa:
            id_width = json.loads(influx.translate(str.maketrans('()', '[]')))
            sql(f"""
              SELECT style FROM {lines} WHERE id = {id_width[0]}
            """)
            sql_res = sql()
            iwidth[int(id_width[1])] = river_add_width(
                iwidth[int(id_width[1])], float(json.loads(sql_res[0][0])[-1])
            )
        width[0] = iwidth[0]
        for i, dist in enumerate(dists):
            width[i+1] = river_add_width(iwidth[i+1], width[i]) + dist * 100
        sql(f"""
          UPDATE {lines} SET style = '{width}' WHERE id = {river[0]}
        """)

def river_add_width(one, two):
    """Add rivers - heuristic for width."""
    return pow(pow(one, 3/2) + pow(two, 3/2), 2/3)

def rivers_network(lines):
    """Prepare width and network of rivers and lakes."""
    max_seg_length = 1 / TILE_NET_SIZE
    sql(f"""
      UPDATE {lines} SET svgid = '',
        wkb_geometry = ST_Segmentize(wkb_geometry, {max_seg_length})
      WHERE type LIKE 'River/%' OR type LIKE 'Lake/%'
    """)
    for level in range(20)[::-1]:
        sql(f"""
          SELECT id, wkb_geometry FROM {lines}
          WHERE type = 'River/{level}/Mouth:end' OR type = 'Lake/{level}'
        """)
        rivers = sql()
        LOGGER.debug("Found %s rivers/lakes to prepare", len(rivers))
        for river in rivers:
            LOGGER.debug("Prepare river/lake %s", river[0])
            sql(f"""
              SELECT id,
                round(
                  ST_LineLocatePoint(
                    wkb_geometry,
                    ST_Intersection('{river[1]}'::geometry, wkb_geometry)
                  ) *
                  (ST_NPoints(wkb_geometry) - 1)
                ),
              type
              FROM {lines}
              WHERE ST_Intersects('{river[1]}'::geometry, wkb_geometry) AND
                GeometryType(ST_Intersection('{river[1]}'::geometry, wkb_geometry)) = 'POINT' AND
                (type = 'River/{level-1}/Mouth:end' OR type = 'Lake/{level-1}')
            """)
            accepts = list(sql())
            # accepts is where *river/lake* flows into.
            if len(accepts) > 0:
                # Bodies into lakes always come in at 0
                if accepts[0][2].startswith("Lake"):
                    accepts[0] = [accepts[0][0], 0]
                sql(f"""
                  UPDATE {lines} SET svgid = concat(svgid, ';') || {river[0], accepts[0][1]}
                  WHERE id = {accepts[0][0]}
                """)

        rivers_width(level, lines)

def embed(lines, lb_geo_a, ru_geo_a, scale):
    """Embed rivers into raster."""
    LOGGER.info("Embed rivers/lakes at %s scale", scale)
    raster_cache = {}
    river_elevation = {}
    for level in range(20)[::-1]:
        sql(f"""
          SELECT id, wkb_geometry, style, ST_NumPoints(wkb_geometry) FROM {lines}
          WHERE ST_Covers(
            ST_Expand(
              ST_Union(ST_Point({lb_geo_a[0]},{lb_geo_a[1]}),ST_Point({ru_geo_a[0]},{ru_geo_a[1]})),0
            ),
            ST_EndPoint(wkb_geometry)
          )
          AND type = 'River/{level}/Mouth:end' OR type = 'Lake/{level}'
        """)
        rivers = sql()
        LOGGER.debug("Found %s rivers/lakes to embed", len(rivers))
        for river in rivers:
            embed_single(river, river_elevation, lines, scale, raster_cache)

    return river_elevation

def handle_connected_rivers(river, river_pts, lines):
    """Handle connected rivers."""
    influx_idx = {}
    sql(f"SELECT svgid FROM {lines} WHERE id = {river[0]}")
    influxs = sql()[0][0].split(";")
    for influx in influxs[1:]:
        influx_a = influx[1:-1].split(",")
        idx = len(river_pts) - int(influx_a[1][:-2]) - 1
        if idx not in influx_idx:
            influx_idx[idx] = [influx_a[0]]
        else:
            influx_idx[idx].append(influx_a[0])
    return influx_idx

def embed_single(river, river_elevation, lines, scale, raster_cache):
    """Embed a single river/lake stretch."""
    LOGGER.debug("Embed river %s", river[0])
    river_elevation[str(river[0])] = []
    sql(f"""
      SELECT ST_X(geo), ST_Y(geo), type FROM (
        SELECT (ST_DumpPoints('{river[1]}'::geometry)).geom AS geo, svgid, type
        FROM {lines} WHERE id = {river[0]}
      )
    """)
    river_pts = sql()
    influx_idx = handle_connected_rivers(river, river_pts, lines)

    for idx, rpt in enumerate(river_pts):
        (_, raster, ras_xy) = get_cache_elevation(rpt[0], rpt[1], scale, raster_cache)
        level = raster[ras_xy[1]][ras_xy[0]]
        if idx in influx_idx:
            for sub_idx in influx_idx[idx]:
                level = min(level, river_elevation[str(sub_idx)][-1])
        if idx > 0:
            level = min(level, river_elevation[str(river[0])][-1])
        river_elevation[str(river[0])].append(level)

    if river_pts[0][2].startswith("Lake"):
        river_elevation[str(river[0])] = min(river_elevation[str(river[0])])

def riverlakes_pres(lines, polygons, river_elevation, scale):
    """Add depth to raster and polygons to presentation layer."""
    LOGGER.info("River and lakes presentation")
    for key in river_elevation:
        if isinstance(river_elevation[key], numbers.Number):
            lake_pres(lines, polygons, river_elevation, scale, key)
        else:
            river_pres(lines, polygons, river_elevation, scale, key)

def lake_pres(lines, polygons, river_elevation, scale, key):
    """Add lake depth to raster and polygons to presentation layer."""
    LOGGER.debug("Present lake polygon: %s", key)
    mod_cache = set()
    raster_cache = {}
    sql(f"""
      INSERT INTO {polygons} (id, geom) (
        SELECT id, ST_MakePolygon(wkb_geometry) FROM {lines} WHERE id = {key}
      )
      RETURNING ST_XMin(geom), ST_YMin(geom), ST_XMax(geom), ST_YMax(geom)
    """)
    pts = sql()[0]
    LOGGER.debug("Present lake raster: %s", key)
    geo_xy = [pts[0], 0]
    while geo_xy[0] < pts[2]:
        geo_xy[1] = pts[1]
        while geo_xy[1] < pts[3]:
            (raster_id, _, ras_xy) = get_cache_elevation(
                geo_xy[0], geo_xy[1], scale, raster_cache
            )
            sql(f"""
              -- This is the outflow. The biggest width and therefore depression.
              SELECT ST_Distance(wkb_geometry, 'POINT({geo_xy[0]} {geo_xy[0]})'::geometry),
                ST_LineLocatePoint(
                  wkb_geometry,
                  ST_ClosestPoint('POINT({geo_xy[0]} {geo_xy[1]})'::geometry, wkb_geometry)
                ),
                style
              FROM {lines} WHERE svgid LIKE '%;{key},%'
            """)
            proxy = sql()[0]
            set_cache_elevation(
                raster_id, ras_xy,
                calc_depress(
                    proxy[:2], [(0, json.loads(proxy[2])[0])], [[0, river_elevation[key]]]
                ),
                raster_cache, mod_cache
            )
            geo_xy[1] += geo_delta(scale)
        geo_xy[0] += geo_delta(scale)
    write_caches(pts, raster_cache, mod_cache, scale)

def river_pres(lines, polygons, river_elevation, scale, key):
    """Add river depth to raster and polygons to presentation layer."""
    LOGGER.debug("Present river polygon: %s", key)
    mod_cache = set()
    raster_cache = {}
    # pylint: disable=locally-disabled,anomalous-backslash-in-string
    preamble = f"""
      WITH
        river AS (
          SELECT regexp_split_to_array(style,'[\[,\]]') AS widths, wkb_geometry
          FROM {lines} WHERE id = {key}
        ),
        vertices AS (
          SELECT (pts).path[1] AS n, (pts).geom AS pgeo, river.widths AS widths,
            river.wkb_geometry AS lgeo
          FROM river
          CROSS JOIN LATERAL ST_DumpPoints(river.wkb_geometry) AS pts
        ),
        radii AS (
          SELECT n, pgeo, widths[n+1]::float/100000 + {EPS} AS rad, lgeo FROM vertices
        ),
        segments AS (
          SELECT n, pgeo, rad, lead(pgeo) OVER (ORDER BY n) AS n_pgeo,
            lead(rad) OVER (ORDER BY n) AS n_rad, lgeo FROM radii
        )
    """
    sql(f"""{preamble}
      SELECT ST_LineLocatePoint(lgeo, pgeo), rad FROM segments ORDER BY n ASC;
    """)
    index_to_width = sql()
    index_to_elevation = [[index_to_width[i][0], e] for i, e in enumerate(river_elevation[key])]
    sql(f"""{preamble}
      INSERT INTO {polygons} (id, geom) (
        SELECT {key}, ST_Union(
          ST_ConvexHull(ST_Collect(ST_Buffer(pgeo, rad), ST_Buffer(n_pgeo, n_rad)))
        )
        FROM segments WHERE n_pgeo IS NOT NULL
        UNION
        SELECT {key} + 100000, ST_Union(
          ST_ConvexHull(ST_Collect(ST_Buffer(pgeo, 2*rad), ST_Buffer(n_pgeo, 2*n_rad)))
        )
        FROM segments WHERE n_pgeo IS NOT NULL
      )
      RETURNING ST_XMin(geom), ST_YMin(geom), ST_XMax(geom), ST_YMax(geom)
    """)
    pts = sql()[1]

    LOGGER.debug("Present river raster: %s", key)
    geo_xy = [pts[0], 0]
    while geo_xy[0] < pts[2]:
        geo_xy[1] = pts[1]
        while geo_xy[1] < pts[3]:
            (raster_id, _, ras_xy) = get_cache_elevation(
                geo_xy[0], geo_xy[1], scale, raster_cache
            )
            sql(f"""
              SELECT ST_Distance(wkb_geometry, 'POINT({geo_xy[0]} {geo_xy[0]})'::geometry),
                ST_LineLocatePoint(
                  wkb_geometry,
                  ST_ClosestPoint('POINT({geo_xy[0]} {geo_xy[1]})'::geometry, wkb_geometry)
                )
              FROM {lines} WHERE id = {key}
            """)
            set_cache_elevation(
                raster_id, ras_xy, calc_depress(sql()[0], index_to_width, index_to_elevation),
                raster_cache, mod_cache
            )
            geo_xy[1] += geo_delta(scale)
        geo_xy[0] += geo_delta(scale)
    sql(f"""
      DELETE FROM {polygons} WHERE id = {key} + 100000
    """)
    write_caches(pts, raster_cache, mod_cache, scale)

def write_caches(pts, raster_cache, mod_cache, scale):
    """Write caches."""
    LOGGER.debug("Write raster caches")
    for raster_id in mod_cache:
        if len(pts) > 4:
            geo_xy = (
                pts[0] + (pts[2] + pts[4] / SCALE) / SCALE,
                pts[1] + (pts[3] + pts[5] / SCALE) / SCALE
            )
        elif len(pts) > 2:
            geo_xy = (pts[0] + pts[2] / SCALE, pts[1] + pts[3] / SCALE)
        else:
            geo_xy = (pts[0], pts[1])
        write_geotiff(
            raster_cache[raster_id], raster_id, geo_xy, 1 / geo_delta(scale)
        )

def calc_depress(dist, index_to_width, index_to_elevation):
    """Calculate the actual embedding into the raster."""
    width = find_rel_avg(dist[1], index_to_width) # degrees!
    elevation = find_rel_avg(dist[1], index_to_elevation)
    relative_dep = (dist[0] / width - 2) * sqrt(width)
    return relative_dep + elevation

def find_rel_avg(length, biarray):
    """Find the river width at relative length."""
    if len(biarray) == 1:
        return biarray[0][1]
    idx = 0
    while biarray[idx][0] < length:
        idx += 1
    # This also works for idx = 0
    return (length - biarray[idx - 1][0]) / (biarray[idx][0] - biarray[idx - 1][0]) * \
        biarray[idx][1] + biarray[idx - 1][1] * \
        (length - biarray[idx][0]) / (biarray[idx - 1][0] - biarray[idx][0])

def main(inpre, outpre, lb_a, ru_a):
    """Main method."""
    (scale, lb_geo_a, ru_geo_a) = get_scale_points(lb_a, ru_a)
    opolygons = f"{outpre}_{scale}_polygons"
    lines = f"{inpre}_lines"

    # Assuming no uphill flows, calculate
    # network and width of rivers and lakes
    rivers_network(lines)

    river_elevation = embed(lines, lb_geo_a, ru_geo_a, scale)

    # Depress rivers into height fields
    riverlakes_pres(lines, opolygons, river_elevation, scale)

def tests(inpre, outpre):
    """Test collection."""
    test_simple()
    test_scale()
    test_width_rivers(inpre, outpre)
    test_width_lakes(inpre, outpre)
    test_pres_rivers(inpre, outpre)
    test_pres_lakes(inpre, outpre)
    test_depth1(inpre, outpre)
    test_depth2(inpre, outpre)

def test_simple():
    """Certain obvious necessities."""
    num_tests = 0
    dist = river_add_width
    assert dist(2, 5) == dist(5, 2)
    assert dist(2, 50) == dist(50, 2)
    assert dist(5, 0) == 5
    assert dist(0, 2) == 2
    assert dist(2, 5) <= dist(dist(2, 3), dist(3, 5))
    assert dist(3, 2) <= dist(dist(3, 5), dist(5, 2))
    assert dist(5, 3) <= dist(dist(5, 2), dist(2, 3))
    num_tests += 1

    numpy.testing.assert_almost_equal(find_rel_avg(0.0, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 0)
    numpy.testing.assert_almost_equal(find_rel_avg(0.1, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 1/3)
    numpy.testing.assert_almost_equal(find_rel_avg(0.2, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 2/3)
    numpy.testing.assert_almost_equal(find_rel_avg(0.3, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 1)
    numpy.testing.assert_almost_equal(find_rel_avg(0.4, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 1.5)
    numpy.testing.assert_almost_equal(find_rel_avg(0.5, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 2)
    numpy.testing.assert_almost_equal(find_rel_avg(0.6, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 2.2)
    numpy.testing.assert_almost_equal(find_rel_avg(0.7, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 2.4)
    numpy.testing.assert_almost_equal(find_rel_avg(0.8, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 2.6)
    numpy.testing.assert_almost_equal(find_rel_avg(0.9, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 2.8)
    numpy.testing.assert_almost_equal(find_rel_avg(1.0, [[0, 0], [0.3, 1], [0.5, 2], [1, 3]]), 3)
    num_tests += 1

    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def test_scale():
    """Scaling from ."""
    num_tests = 0

    num_tests += 1
    lb_a = ["0", "0"]
    ru_a = ["1", "1"]
    result = get_scale_points(lb_a, ru_a)
    assert result == ("atlas", [0, 0], [1, 1])

    num_tests += 1
    lb_a += ["1", "1"]
    ru_a += ["0", "0"]
    result = get_scale_points(lb_a, ru_a)
    assert result == ("domain", [1/16, 1/16], [1, 1])

    num_tests += 1
    lb_a += ["10", "10"]
    ru_a += ["0", "0"]
    result = get_scale_points(lb_a, ru_a)
    assert result == ("local", [1/16 + 10/256, 1/16 + 10/256], [1, 1])

    num_tests += 1
    lb_a = ["3", "11", "5", "13", "7", "17"]
    ru_a = ["17", "7", "13", "5", "11", "3"]
    result = get_scale_points(lb_a, ru_a)
    assert result == (
        "local", [3 + 5/16 + 7/256, 11 + 13/16 + 17/256], [17 + 13/16 + 11/256, 7 + 5/16 + 3/256]
    )

    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def test_pres_rivers(inpre, outpre):
    """Test river presentation."""
    raster_cache = {}
    num_tests = 0
    lines = f"{inpre}_lines"
    polygons = f"{outpre}_atlas_polygons"
    raster = numpy.full((TILE_GROSS_SIZE, TILE_GROSS_SIZE), 30, numpy.float32)
    write_geotiff(raster, "0.0", (0, 0), 1)
    write_geotiff(raster, "-1.0", (0, 0), 1)
    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, style, wkb_geometry) VALUES
        -- Small Maeander
        (
          10001, 'River/0/Mouth:end', '[0, 1000, 2000, 4000]',
          'LINESTRING(.875 .75, .5 .75, .5 .5, 0 .5)'::geometry
        )
    """)
    river_elevation = {"10001": [30, 20, 10, 0]}
    riverlakes_pres(lines, polygons, river_elevation, "atlas")
    sql(f"""
      SELECT
        ST_Covers(geom, ST_Buffer('POINT(.875 .75)'::geometry, {EPS/2})),
        ST_Covers(geom, ST_Buffer('POINT(.875 .75)'::geometry, {3*EPS/2})),
        ST_Covers(geom, ST_Buffer('POINT(.5 .75)'::geometry, 1000/100000 + {EPS/2})),
        ST_Covers(geom, ST_Buffer('POINT(.5 .75)'::geometry, 1000/100000 + {3*EPS/2})),
        ST_Covers(geom, ST_Buffer('POINT(.5 .5)'::geometry, 2000/100000 + {EPS/2})),
        ST_Covers(geom, ST_Buffer('POINT(.5 .5)'::geometry, 2000/100000 + {3*EPS/2})),
        ST_Covers(geom, ST_Buffer('POINT(0 .5)'::geometry, 4000/100000 + {EPS/2})),
        ST_Covers(geom, ST_Buffer('POINT(0 .5)'::geometry, 4000/100000 + {3*EPS/2}))
      FROM {polygons} WHERE id = 10001
    """)
    result = sql()[0]
    numpy.array_equal(result, [True, True, False, False])
    num_tests += 1

    geo_x = .875
    geo_y = .75
    while geo_x > .5:
        geo_x -= 1 / TILE_NET_SIZE
        (_, raster, ras_xy) = get_cache_elevation(geo_x, geo_y, "atlas", raster_cache)
        assert raster[ras_xy[1]][ras_xy[0]] >= 20-1 and raster[ras_xy[1]][ras_xy[0]] <= 30
    num_tests += 1

    geo_x = .5
    geo_y = .75
    while geo_y > .5:
        geo_y -= 1 / TILE_NET_SIZE
        (_, raster, ras_xy) = get_cache_elevation(geo_x, geo_y, "atlas", raster_cache)
        assert raster[ras_xy[1]][ras_xy[0]] >= 10-1 and raster[ras_xy[1]][ras_xy[0]] <= 20
    num_tests += 1

    geo_x = .5
    geo_y = .5
    while geo_x > 0:
        geo_x -= 1 / TILE_NET_SIZE
        (_, raster, ras_xy) = get_cache_elevation(geo_x, geo_y, "atlas", raster_cache)
        assert raster[ras_xy[1]][ras_xy[0]] >= 0-1 and raster[ras_xy[1]][ras_xy[0]] <= 10
    num_tests += 1

    numpy.not_equal(raster, read_geotiff("0.0", 1))
    numpy.not_equal(raster, read_geotiff("-1.0", 1))
    num_tests += 1

    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def test_pres_lakes(inpre, outpre):
    """Test lake presentation."""
    raster_cache = {}
    num_tests = 0
    lines = f"{inpre}_lines"
    polygons = f"{outpre}_atlas_polygons"
    raster = numpy.full((TILE_GROSS_SIZE, TILE_GROSS_SIZE), 30, numpy.float32)
    write_geotiff(raster, "0.0", (0, 0), 1)
    write_geotiff(raster, "-1.0", (0, 0), 1)

    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, style, svgid, wkb_geometry) VALUES
        -- Out
        (
          10001, 'River/0/Mouth:end', '[100, 200]', ';10002,0', 'LINESTRING(.5 .5, 0 .5)'::geometry
        ),
        -- Lake
        (
          10002, 'Lake/1', '[0, 2000]', '', 'LINESTRING(.5 .5, .6 .6, .7 .5, .6 .4, .5 .5)'::geometry
        )
    """)
    river_elevation = {"10001": [20, 0], "10002": 20}

    riverlakes_pres(lines, polygons, river_elevation, "atlas")

    geo_x = .5
    while geo_x < .7:
        geo_y = .5 - abs(.6 - geo_x)
        while geo_y < .5 + abs(.6 - geo_x):
            (_, raster, ras_xy) = get_cache_elevation(geo_x, geo_y, "atlas", raster_cache)
            assert raster[ras_xy[1]][ras_xy[0]] < 20
            geo_y += 1 / TILE_NET_SIZE
        geo_x += 1 / TILE_NET_SIZE
    assert raster[0][0] == 30
    num_tests += 1

    numpy.not_equal(raster, read_geotiff("0.0", 1))
    numpy.not_equal(raster, read_geotiff("-1.0", 1))
    num_tests += 1

    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def test_width_rivers(inpre, outpre):
    """Test river width."""
    num_tests = 0
    lines = f"{inpre}_lines"
    polygons = f"{outpre}_atlas_polygons"
    # two connects to main in middle
    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- Runs to center then left
        (10001, 'River/0/Mouth:end', 'LINESTRING(.875 .5, 0 .5)'::geometry),
        -- Runs south to 1001 (96)
        (10002, 'River/1/Mouth:end', 'LINESTRING(.5 .875, .5 .5)'::geometry),
        -- Runs from north to 1001 (64)
        (10003, 'River/1/Mouth:end', 'LINESTRING(.5 .25, .5 .5)'::geometry)
    """)
    rivers_network(lines)
    sql(f"""
      SELECT style from {lines} ORDER BY id
    """)
    rivers = sql()
    desired = [
        [100/256 * i for i in range(225)],
        [100/256 * i for i in range(97)],
        [100/256 * i for i in range(65)]
    ]
    for idx in range(96, 225):
        desired[0][idx] = river_add_width(
            desired[0][95], river_add_width(100/256 * 96, 100/256 * 64)
        ) \
        + 100/256 * (idx - 95)
    numpy.testing.assert_allclose(json.loads(rivers[2][0]), desired[2])
    numpy.testing.assert_allclose(json.loads(rivers[1][0]), desired[1])
    numpy.testing.assert_allclose(json.loads(rivers[0][0]), desired[0])
    num_tests += 1

    # one connect to end of main
    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- Runs to center then left
        (10001, 'River/0/Mouth:end', 'LINESTRING(.75 .5, 0 .5)'::geometry),
        -- Runs south to 1001
        (10002, 'River/1/Mouth:end', 'LINESTRING(.875 .5, .75 .5)'::geometry)
    """)
    rivers_network(lines)
    sql(f"""
      SELECT style from {lines} ORDER BY id
    """)
    rivers = sql()
    desired = [
        [100/256 * i for i in range(32, 225)],
        [100/256 * i for i in range(33)]
    ]
    numpy.testing.assert_allclose(json.loads(rivers[0][0]), desired[0])
    numpy.testing.assert_allclose(json.loads(rivers[1][0]), desired[1])
    num_tests += 1
    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def test_width_lakes(inpre, outpre):
    """Test lake width."""
    num_tests = 0
    lines = f"{inpre}_lines"
    polygons = f"{outpre}_atlas_polygons"
    # One lake, one river
    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- Out
        (10001, 'River/0/Mouth:end', 'LINESTRING(.5 .5, 0 .5)'::geometry),
        -- Lake
        (10002, 'Lake/1', 'LINESTRING(.5 .5, .6 .6, .7 .5, .6 .4, .5 .5)'::geometry)
    """)
    rivers_network(lines)
    sql(f"""
      SELECT style, svgid from {lines} ORDER BY id
    """)
    rivers = sql()
    desired = [
        [20 + 100/256 * i for i in range(129)],
        [0, 20]
    ]
    numpy.testing.assert_allclose(json.loads(rivers[1][0]), desired[1])
    numpy.testing.assert_allclose(json.loads(rivers[0][0]), desired[0])
    num_tests += 1

    # Lake, river, lake, river
    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- Out
        (10001, 'River/0/Mouth:end', 'LINESTRING(.25 .5, 0 .5)'::geometry),
        -- Lake
        (10002, 'Lake/1', 'LINESTRING(.25 .5, .3 .45, .35 .5, .3 .55, .25 .5)'::geometry),
        -- Connect
        (10003, 'River/2/Mouth:end', 'LINESTRING(.60 .5, .35 .5)'::geometry),
        -- Lake
        (10004, 'Lake/3', 'LINESTRING(.6 .5, .65 .55, .7 .5, .65 .45, .6 .5)'::geometry)
    """)
    rivers_network(lines)
    sql(f"""
      SELECT style from {lines} ORDER BY id
    """)
    rivers = sql()
    desired = [
        [20 + 6400/256 + 100/256 * i for i in range(65)],
        [10 + 6400/256, 20 + 6400/256],
        [10 + 100/256 * i for i in range(65)],
        [0, 10]
    ]
    numpy.testing.assert_allclose(json.loads(rivers[3][0]), desired[3])
    numpy.testing.assert_allclose(json.loads(rivers[2][0]), desired[2])
    numpy.testing.assert_allclose(json.loads(rivers[1][0]), desired[1])
    numpy.testing.assert_allclose(json.loads(rivers[0][0]), desired[0])
    num_tests += 1

    # 2 x (Lake, river), lake, river
    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- Out
        (10001, 'River/0/Mouth:end', 'LINESTRING(.25 .5, 0 .5)'::geometry),
        -- Lake
        (10002, 'Lake/1', 'LINESTRING(.3 .45, .35 .5, .3 .55, .25 .5, .3 .45)'::geometry),
        -- Connect 2-4
        (10003, 'River/2/Mouth:end', 'LINESTRING(.3 .8, .3 .55)'::geometry),
        -- Lake
        (10004, 'Lake/3', 'LINESTRING(.3 .8, .35 .85, .3 .9, .25 .85, .3 .8)'::geometry),
        -- Connect 2-6
        (10005, 'River/2/Mouth:end', 'LINESTRING(.3 .2, .3 .45)'::geometry),
        -- Lake
        (10006, 'Lake/3', 'LINESTRING(.3 .2, .35 .15, .3 .1, .25 .15, .3 .2)'::geometry)
    """)
    rivers_network(lines)
    sql(f"""
      SELECT style, svgid, id from {lines} ORDER BY id
    """)
    rivers = sql()
    two_arms = river_add_width(10 + 6400/256, 10 + 6400/256)
    desired = [
        [two_arms + 10 + 100/256 * i for i in range(65)],
        [two_arms, two_arms + 10],
        [10 + 100/256 * i for i in range(65)],
        [0, 10],
        [10 + 100/256 * i for i in range(65)],
        [0, 10]
    ]
    numpy.testing.assert_allclose(json.loads(rivers[5][0]), desired[5])
    numpy.testing.assert_allclose(json.loads(rivers[4][0]), desired[4])
    numpy.testing.assert_allclose(json.loads(rivers[3][0]), desired[3])
    numpy.testing.assert_allclose(json.loads(rivers[2][0]), desired[2])
    numpy.testing.assert_allclose(json.loads(rivers[1][0]), desired[1])
    numpy.testing.assert_allclose(json.loads(rivers[0][0]), desired[0])
    num_tests += 1

    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def test_depth1(inpre, outpre):
    """Test determine_depth."""
    lines = f"{inpre}_lines"
    polygons = f"{outpre}_atlas_polygons"
    # (0,0) - (1,1)
    raster = numpy.full((TILE_GROSS_SIZE, TILE_GROSS_SIZE), 0, numpy.float32)
    num_tests = 0

    num_tests += 1
    for ras_x in range(TILE_GROSS_SIZE):
        for ras_y in range(TILE_GROSS_SIZE):
            raster[ras_y][ras_x] = min(ras_x, TILE_NET_SIZE - ras_x)
    write_geotiff(raster, "0.0", (0, 0), 1)
    write_geotiff(raster, "-1.0", (0, 0), 1)
    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- runs from 32 over ridge down to 0
        (10001, 'River/0/Mouth:end', 'LINESTRING(.875 .5, 0 .5)'::geometry)
    """)
    rivers_network(lines)
    river_elevation = embed(lines, [0, 0], [1, 1], "atlas")
    assert len(river_elevation) == 1
    length = len(river_elevation['10001'])
    desired = [min(i, 32) for i in range(length)]
    desired.reverse()
    numpy.testing.assert_array_equal(river_elevation['10001'], desired)

    num_tests += 1
    # Use previous raster
    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- runs from 32 over ridge down to 0
        (10001, 'River/0/Mouth:end', 'LINESTRING(.875 .5, 0 .5)'::geometry),
        -- runs from 64 at 30 deg angle towards end of 10001 (at 32)
        (10002, 'River/1/Mouth:end', 'LINESTRING(.75 .75, .875 .5)'::geometry)
    """)
    rivers_network(lines)
    river_elevation = embed(lines, [0, 0], [1, 1], "atlas")
    assert len(river_elevation) == 2
    length = len(river_elevation['10002'])
    desired = [32 + i/(length - 1) * 32 for i in range(length)]
    desired.reverse()
    numpy.testing.assert_allclose(river_elevation['10002'], desired, atol=1)

    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def test_depth2(inpre, outpre):
    """Test determine_depth."""
    lines = f"{inpre}_lines"
    polygons = f"{outpre}_atlas_polygons"
    # (0,0) - (1,1)
    raster = numpy.full((TILE_GROSS_SIZE, TILE_GROSS_SIZE), 0, numpy.float32)
    num_tests = 0

    num_tests += 1
    for ras_x in range(TILE_GROSS_SIZE):
        for ras_y in range(TILE_GROSS_SIZE):
            raster[ras_y][ras_x] = ras_x
    write_geotiff(raster, "0.0", (0, 0), 1)
    write_geotiff(raster, "-1.0", (0, 0), 1)
    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- Cuts ravine from 32 to x = .125 then down to 0
        (10001, 'River/0/Mouth:end', 'LINESTRING(.875 .5, 0 .5)'::geometry),
        -- Runs at constant 128 towards 10001
        (10002, 'River/1/Mouth:end', 'LINESTRING(.5 .875, .5 .5)'::geometry),
        -- Runs at constant 128 towards 10001
        (10003, 'River/1/Mouth:end', 'LINESTRING(.5 .125, .5 .5)'::geometry)
    """)
    rivers_network(lines)
    river_elevation = embed(lines, [0, 0], [1, 1], "atlas")
    assert len(river_elevation) == 3
    length = len(river_elevation['10001'])
    desired = [224 - i for i in range(length)]
    numpy.testing.assert_allclose(river_elevation['10001'], desired, atol=1)
    length = len(river_elevation['10002'])
    desired = [128 for i in range(length)]
    desired.reverse()
    numpy.testing.assert_allclose(river_elevation['10002'], desired, atol=1)
    length = len(river_elevation['10003'])
    desired = [128 for i in range(length)]
    numpy.testing.assert_allclose(river_elevation['10003'], desired, atol=1)

    num_tests += 1
    sql(f"""
      DELETE FROM {lines}; DELETE FROM {polygons};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        (10001, 'Lake/0', 'LINESTRING(.25 .25, .25 .75, .75 .75, .75 .25, .25 .25)'::geometry)
    """)
    rivers_network(lines)
    river_elevation = embed(lines, [0, 0], [1, 1], "atlas")
    assert len(river_elevation) == 1
    assert river_elevation['10001'] == 256/4

    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")
