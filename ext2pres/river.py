#!/usr/bin/python
"""
Creates some default heights.
"""
import logging
import json
import inspect
import numpy
from ext2pres import sql, read_geotiff, write_geotiff, get_rastered
from ext2pres import TILE_NET_SIZE, TILE_GROSS_SIZE, SCALE

EPS = 1e-7 # 1cm
LOGGER = logging.getLogger(__name__)

def get_elevation(geo_x, geo_y, scale):
    """Get the elevation at coordinates."""
    height = -13200
    geo_x = (geo_x + 180) % 360 - 180
    pts = get_rastered(geo_x, geo_y)
    if scale == "local":
        raster_id = ".".join([str(p) for p in pts[0:6]])
        LOGGER.debug("need local %s", raster_id)
        raster = read_geotiff(raster_id, 1)
        ras_xy = (pts[6], pts[7])
    if scale == "domain":
        raster_id = ".".join([str(p) for p in pts[0:4]])
        LOGGER.debug("need domain %s", raster_id)
        raster = read_geotiff(raster_id, 1)
        ras_xy = int(pts[4] * SCALE + pts[6] / SCALE), int(pts[5] * SCALE + pts[7] / SCALE)
    if scale == "atlas":
        raster_id = ".".join([str(p) for p in pts[0:2]])
        LOGGER.debug("need atlas %s", raster_id)
        raster = read_geotiff(raster_id, 1)
        ras_xy = int(pts[2] * SCALE + pts[4]), int(pts[3] * SCALE + pts[5])
    if raster is None:
        LOGGER.error("Raster %s not found. Assume under water.", raster_id)
        return height
    return raster[ras_xy[1]][ras_xy[0]]

def determine_width(level, lines):
    """Determine river width in meters."""
    LOGGER.info("Determine river width level %s", level)
    sql(f"""
      SELECT t1.id, type, ARRAY_AGG(dist) FROM {lines} AS t1, LATERAL (
        SELECT ST_Distance((pts).geom, LAG((pts).geom) OVER (ORDER BY (pts).path)) AS dist FROM (
          SELECT ST_DumpPoints(wkb_geometry) AS pts FROM {lines} where id = t1.id
        )
      )
      WHERE type LIKE 'River/{level}/Mouth:end'
      GROUP BY id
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
            iwidth[int(id_width[1])] = river_add_width(
                iwidth[int(id_width[1])], float(json.loads(sql()[0][0])[-1])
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

def prepare(lines):
    """Select initial elevation for rivers."""
    max_seg_length = 1 / TILE_NET_SIZE
    sql(f"""
      UPDATE {lines} SET svgid = '',
        wkb_geometry = ST_Segmentize(wkb_geometry, {max_seg_length})
      WHERE type LIKE 'River/%';
      DELETE FROM {lines}
      WHERE type LIKE 'River/%' AND ST_Length(wkb_geometry) = 0;

    """)
    for level in range(20)[::-1]:
        sql(f"""
          SELECT id, wkb_geometry FROM {lines} WHERE type = 'River/{level}/Mouth:end'
        """)
        rivers = sql()
        LOGGER.debug("Found %s rivers to prepare", len(rivers))
        for river in rivers:
            LOGGER.debug("Prepare river %s", river[0])
            sql(f"""
              SELECT id,
                round(
                  ST_LineLocatePoint(
                    wkb_geometry,
                    ST_Intersection('{river[1]}'::geometry, wkb_geometry)
                  ) *
                  (ST_NPoints(wkb_geometry) - 1)
                )
              FROM {lines}
              WHERE ST_Intersects('{river[1]}'::geometry, wkb_geometry) AND
                GeometryType(ST_Intersection('{river[1]}'::geometry, wkb_geometry)) = 'POINT' AND
                type = 'River/{level-1}/Mouth:end'
            """)
            accepts = sql()
            if len(accepts) > 0:
                sql(f"""
                  UPDATE {lines} SET svgid = concat(svgid, ';') || {river[0], accepts[0][1]}
                  WHERE id = {accepts[0][0]}
                  returning svgid
                """)
        determine_width(level, lines)

def embed(lines, lb_a, ru_a):
    """Embed rivers into raster."""
    lb_pts = [int(lb_a[0]), int(lb_a[1])]
    ru_pts = [int(ru_a[0]), int(ru_a[1])]
    scale = "atlas"
    if len(lb_pts) > 2:
        lb_pts[0] += int(lb_a[2])
        lb_pts[1] += int(lb_a[3])
        ru_pts[0] += int(ru_a[2])
        ru_pts[1] += int(ru_a[3])
        scale = "domain"
    if len(lb_pts) > 4:
        lb_pts[0] += int(lb_a[4])
        lb_pts[1] += int(lb_a[5])
        ru_pts[0] += int(ru_a[4])
        ru_pts[1] += int(ru_a[5])
        scale = "local"
    LOGGER.info("Embed rivers")
    river_elev = {}
    for level in range(20)[::-1]:
        sql(f"""
          SELECT id, wkb_geometry, style, ST_NumPoints(wkb_geometry) FROM {lines}
          WHERE ST_Covers(
            ST_Expand(
              ST_Union(ST_Point({lb_pts[0]},{lb_pts[1]}),ST_Point({ru_pts[0]},{ru_pts[1]})),0
            ),
            ST_EndPoint(wkb_geometry)
          )
          AND type = 'River/{level}/Mouth:end'
        """)
        rivers = sql()
        LOGGER.debug("Found %s rivers to embed", len(rivers))
        for river in rivers:
            LOGGER.debug("Embed river %s", river[0])
            embed_single(river, level, river_elev, lines, scale)

    return river_elev

def embed_single(river, level, river_elev, lines, scale):
    """Embed a single river stretch."""
    LOGGER.info("Embed river %s", river[0])
    river_elev[str(river[0])] = []
    sql(f"""
      SELECT ST_X(geo), ST_Y(geo) FROM (
        SELECT (ST_DumpPoints('{river[1]}'::geometry)).geom AS geo, svgid
        FROM {lines} WHERE id = {river[0]}
      )
    """)
    river_pts = sql()

    # Handle connected rivers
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
    for idx, rpt in enumerate(river_pts):
        level = get_elevation(rpt[0], rpt[1], scale)
        if idx in influx_idx:
            for sub_idx in influx_idx[idx]:
                level = min(level, river_elev[str(sub_idx)][-1])
        if idx > 0:
            level = min(level, river_elev[str(river[0])][-1])
        river_elev[str(river[0])].append(level)

def pres_rivers(lines, polygons, river_elev):
    """Add rivers to presentation layer."""
    LOGGER.info("River presentation")
    for key, elev in river_elev.items():
        LOGGER.debug("Present river %s", key)
        # pylint: disable=locally-disabled,anomalous-backslash-in-string
        sql(f"""
          WITH
            river AS (
              SELECT regexp_split_to_array(style,'[\[,\]]') AS widths, wkb_geometry
              FROM {lines} WHERE id = {key}
            ),
            vertices AS (
              SELECT (pts).path[1] AS n, (pts).geom AS pgeo, river.widths AS widths
              FROM river
              CROSS JOIN LATERAL ST_DumpPoints(river.wkb_geometry) AS pts
            ),
            radii AS (
              SELECT n, pgeo, widths[n+1]::float/100000 + {EPS} AS rad FROM vertices
            ),
            segments AS (
              SELECT n, pgeo, rad, lead(pgeo) OVER (ORDER BY n) AS n_pgeo, lead(rad) OVER (ORDER BY n) AS n_rad FROM radii
            )
          INSERT INTO {polygons} (id, geom) (
            SELECT {key}, ST_Union(
              ST_ConvexHull(ST_Collect(ST_Buffer(pgeo, rad), ST_Buffer(n_pgeo, n_rad)))
            )
            FROM segments WHERE n_pgeo IS NOT NULL
          )
        """)
            # river-depth = sqrt(width/2)
            # center-river-elevation = elev - 2 river-depth
            # river-surface-elev = elev - river-depth

def main(inpre, outpre, lb_a, ru_a):
    """Main method."""
    opolygons = f"{outpre}_atlas_polygons"
    lines = f"{inpre}_lines"

    # Initialize

    prepare(lines)
    river_elev = embed(lines, lb_a, ru_a)
    pres_rivers(lines, opolygons, river_elev)

def tests(inpre, outpre):
    """Test collection."""
    test_add()
    test_width(inpre)
    test_pres(inpre, outpre)
    test_depth(inpre)

def test_add():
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
    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def test_pres(inpre, outpre):
    """Test width."""
    num_tests = 0
    lines = f"{inpre}_lines"
    polygons = f"{outpre}_atlas_polygons"
    sql(f"""
      DELETE FROM {lines};
      INSERT INTO {lines} (id, type, style, wkb_geometry) VALUES
        -- Small Maeander
        (
          10001, 'River/0/Mouth:end', '[0, 0.00375, 0.00625, 0.01125]',
          'LINESTRING(.875 .75, .5 .75, .5 .5, 0 .5)'::geometry
        )
    """)
    river_elev = {"10001": [0, 0, 0, 0]}
    pres_rivers(lines, polygons, river_elev)
    sql(f"""
      SELECT ST_AsText(geom) FROM {polygons} WHERE id = 10001
    """)
    river = json.loads(sql()[0][0][8:-1].translate(str.maketrans('() ', '[],')))
    # This was eye-balled. If the algorithmic parameters change, this
    # has to be done again.
    desired = [
        -0.000000041456693, 0.499999791583128, -0.000000081320229, 0.499999803675599,
        -0.000000118058675, 0.499999823312707, -0.000000150260191, 0.499999849739809,
        -0.000000176687293, 0.499999881941326, -0.000000196324401, 0.499999918679771,
        -0.000000208416872, 0.499999958543307, -0.000000212500000, 0.500000000000000,
        -0.000000208416872, 0.500000041456693, -0.000000196324401, 0.500000081320229,
        -0.000000176687293, 0.500000118058674, -0.000000150260191, 0.500000150260191,
        -0.000000118058675, 0.500000176687293, -0.000000081320229, 0.500000196324401,
        -0.000000041456693, 0.500000208416872, -0.000000000000000, 0.500000212500000,
        0.499999837500016, 0.500000162500016, 0.499999862500000, 0.750000000000000,
        0.499999865142024, 0.750000026824919, 0.499999872966564, 0.750000052618972,
        0.499999885672928, 0.750000076390907, 0.499999902772818, 0.750000097227182,
        0.499999923609093, 0.750000114327072, 0.499999947381028, 0.750000127033436,
        0.499999973175081, 0.750000134857976, 0.500000000000000, 0.750000137500000,
        0.875000000000000, 0.750000100000000, 0.875000019509032, 0.750000098078528,
        0.875000038268343, 0.750000092387953, 0.875000055557023, 0.750000083146961,
        0.875000070710678, 0.750000070710678, 0.875000083146961, 0.750000055557023,
        0.875000092387953, 0.750000038268343, 0.875000098078528, 0.750000019509032,
        0.875000100000000, 0.750000000000000, 0.875000098078528, 0.749999980490968,
        0.875000092387953, 0.749999961731657, 0.875000083146961, 0.749999944442977,
        0.875000070710678, 0.749999929289322, 0.875000055557023, 0.749999916853039,
        0.875000038268343, 0.749999907612047, 0.875000019509032, 0.749999901921472,
        0.875000000000000, 0.749999900000000, 0.500000137500014, 0.749999862500014,
        0.500000162500000, 0.500000000000000, 0.500000159377608, 0.499999968297823,
        0.500000150130424, 0.499999937813942, 0.500000135113812, 0.499999909719837,
        0.500000114904852, 0.499999885095148, 0.500000090280163, 0.499999864886188,
        0.500000062186058, 0.499999849869576, 0.500000031702177, 0.499999840622392,
        0.500000000000000, 0.499999837500000, 0.000000000000000, 0.499999787500000,
        -0.000000041456693, 0.499999791583128
    ]
    numpy.testing.assert_allclose(river, desired, atol=1e-10)
    num_tests += 1
    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def test_width(inpre):
    """Test width."""
    num_tests = 0
    lines = f"{inpre}_lines"
    # two connects to main in middle
    sql(f"""
      DELETE FROM {lines};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- Runs to center then left
        (10001, 'River/0/Mouth:end', 'LINESTRING(.875 .5, 0 .5)'::geometry),
        -- Runs south to 1001 (96)
        (10002, 'River/1/Mouth:end', 'LINESTRING(.5 .875, .5 .5)'::geometry),
        -- Runs from north to 1001 (64)
        (10003, 'River/1/Mouth:end', 'LINESTRING(.5 .25, .5 .5)'::geometry)
    """)
    prepare(lines)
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
      DELETE FROM {lines};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- Runs to center then left
        (10001, 'River/0/Mouth:end', 'LINESTRING(.75 .5, 0 .5)'::geometry),
        -- Runs south to 1001
        (10002, 'River/1/Mouth:end', 'LINESTRING(.875 .5, .75 .5)'::geometry)
    """)
    prepare(lines)
    sql(f"""
      SELECT style from {lines} ORDER BY id
    """)
    rivers = sql()
    desired = [
        [100/256 * i for i in range(32, 225)],
        [100/256 * i for i in range(33)]
    ]
    numpy.testing.assert_allclose(json.loads(rivers[1][0]), desired[1])
    numpy.testing.assert_allclose(json.loads(rivers[0][0]), desired[0])
    num_tests += 1
    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def test_depth(inpre):
    """Test determine_depth."""
    lines = f"{inpre}_lines"
    # (0,0) - (1,1)
    raster = numpy.full((TILE_GROSS_SIZE, TILE_GROSS_SIZE), 0, numpy.float32)
    num_tests = 0

    num_tests += 1
    for ras_x in range(TILE_GROSS_SIZE):
        for ras_y in range(TILE_GROSS_SIZE):
            raster[ras_y][ras_x] = min(ras_x, TILE_NET_SIZE - ras_x)
    write_geotiff(raster, "0.0", (0, 0), 256)
    sql(f"""
      DELETE FROM {lines};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- runs from 32 over ridge down to 0
        (10001, 'River/0/Mouth:end', 'LINESTRING(.875 .5, 0 .5)'::geometry)
    """)

    prepare(lines)
    river_elev = embed(lines, [0, 0], [1, 1])
    assert len(river_elev) == 1
    length = len(river_elev['10001'])
    desired = [min(i, 32) for i in range(length)]
    desired.reverse()
    numpy.testing.assert_array_equal(river_elev['10001'], desired)

    num_tests += 1
    # Use previous raster
    sql(f"""
      DELETE FROM {lines};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- runs from 32 over ridge down to 0
        (10001, 'River/0/Mouth:end', 'LINESTRING(.875 .5, 0 .5)'::geometry),
        -- runs from 64 at 30 deg angle towards end of 10001 (at 32)
        (10002, 'River/1/Mouth:end', 'LINESTRING(.75 .75, .875 .5)'::geometry)
    """)
    prepare(lines)
    river_elev = embed(lines, [0, 0], [1, 1])
    assert len(river_elev) == 2
    length = len(river_elev['10002'])
    desired = [32 + i/(length - 1) * 32 for i in range(length)]
    desired.reverse()
    numpy.testing.assert_allclose(river_elev['10002'], desired, atol=1)

    num_tests += 1
    for ras_x in range(TILE_GROSS_SIZE):
        for ras_y in range(TILE_GROSS_SIZE):
            raster[ras_y][ras_x] = ras_y
    write_geotiff(raster, "0.0", (0, 0), 256)
    sql(f"""
      DELETE FROM {lines};
      INSERT INTO {lines} (id, type, wkb_geometry) VALUES
        -- Runs at constant 128
        (10001, 'River/0/Mouth:end', 'LINESTRING(.875 .5, 0 .5)'::geometry),
        (10002, 'River/1/Mouth:end', 'LINESTRING(.5 .875, .5 .5)'::geometry),
        -- Runs from 32 towards 10001 (128)
        (10003, 'River/1/Mouth:end', 'LINESTRING(.5 .125, .5 .5)'::geometry)
    """)

    prepare(lines)
    river_elev = embed(lines, [0, 0], [1, 1])
    assert len(river_elev) == 3
    length = len(river_elev['10001'])
    desired = [32 if i > 127 else 128 for i in range(length)]
    numpy.testing.assert_allclose(river_elev['10001'], desired, atol=1)
    length = len(river_elev['10002'])
    desired = [128 + i for i in range(length)]
    desired.reverse()
    numpy.testing.assert_allclose(river_elev['10002'], desired, atol=1)
    length = len(river_elev['10003'])
    desired = [32 for i in range(length)]
    numpy.testing.assert_allclose(river_elev['10003'], desired, atol=1)

    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")
