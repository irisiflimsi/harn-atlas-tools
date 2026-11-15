#!/usr/bin/python
"""
Creates some default heights.
"""
import os
import logging
import math
import inspect
import rasterio
import numpy
from ext2pres import sql, calc_bary, read_geotiff, write_geotiff, write_sql
from ext2pres import NO_DATA, TILE_NET_SIZE, TILE_GROSS_SIZE, SCALE
from ext2pres.raster import LOCAL_DEV_H, neighbor_id, Dir

LOGGER = logging.getLogger(__name__)

def get_partitions(polygons, pts):
    """Get partition of covered area."""
    # partitions[lvl][{base:id,holes:[holes]}]
    partitions = []
    level = 0
    while True:
        # Base
        sql(f"""
          SELECT id, wkb_geometry FROM {polygons}
          WHERE type = '{10*level}' AND
            ST_Intersects(wkb_geometry, ST_MakeEnvelope({pts[0]}, {pts[1]}, {pts[2]}, {pts[3]}))
        """)
        base_list = []
        found_list = sql()
        for found in found_list:
            # Holes
            sql(f"""
              SELECT id FROM {polygons}
              WHERE (type = '{10*level + 10}' OR type = '{10*level - 10}') AND
                ST_Covers('{found[1]}'::geometry, wkb_geometry)
            """)
            holes = sql()
            base_list.append({"base": found[0], "holes": [h[0] for h in holes]})
        if len(found_list) == 0:
            break
        partitions.append(base_list)
        level += 1
    return partitions

def handle_partitions(polygons, partitions, pts):
    """Handle all partitions for a single point."""
    for partition in partitions:
        for pline in partition:
            sql(f"""
              SELECT ST_Covers(wkb_geometry, 'POINT({pts[0]} {pts[1]})'::geometry)
              FROM {polygons}
              WHERE id = {pline['base']}
            """)
            if sql()[0][0]:
                hole_c = f"id IN ({','.join([str(p) for p in pline['holes']])})"
                if hole_c.endswith('()'):
                    hole_c = "FALSE"
                diam = 0
                if hole_c == "FALSE":
                    sql(f"""
                      SELECT ST_MaxDistance(wkb_geometry, wkb_geometry)
                      FROM {polygons} WHERE id = {pline['base']}
                    """)
                    diam = float(sql()[0][0])
                else:
                    sql(f"""
                      SELECT bool_or(ST_Covers(wkb_geometry, 'POINT({pts[0]} {pts[1]})'::geometry))
                      FROM {polygons} WHERE {hole_c}
                    """)
                    if sql()[0][0]:
                        continue
                sql(f"""
                  SELECT poly.type,
                    ST_Distance(
                      'POINT({pts[0]} {pts[1]})'::geometry, ST_Boundary(poly.wkb_geometry)
                    )
                  FROM {polygons} AS poly
                  WHERE id = {pline['base']} OR {hole_c}
                """)
                sql_sorted = sorted(sql(), key=lambda x: float(x[0]))
                spread = LOCAL_DEV_H if diam > 0 else 0
                ret = calc_bary(sql_sorted, diam, spread)
                return ret
    return 0

def read_dedicated_geotiff(band):
    """Read the raster from GeoTIFF."""
    patch = rasterio.open(f"height_Cherafir.tif", mode="r")
    return numpy.asarray(patch.read(band))

def write_dedicated_geotiff(field, geo, dim):
    """Write the raster into a GeoTIFF. This is NET, not GROSS sized!"""
    scale = TILE_NET_SIZE * SCALE * SCALE
    patch = rasterio.open(
        f"height_Cherafir.tif", height=dim[1], width=dim[0],
        driver="GTiff", count=1, nodata=NO_DATA, dtype='int16', crs=None, mode="w",
        transform=rasterio.transform.Affine(1/scale, 0, geo[0], 0, 1/scale, geo[1], 0, 0, 1)
    )
    patch.write(field, 1)

def get_dimensions(polygons):
    """Get the dimensions of the local map."""
    sql(f"""
      SELECT ST_Xmin(wkb_geometry), ST_Ymin(wkb_geometry),
        ST_Xmax(wkb_geometry), ST_Ymax(wkb_geometry)
      FROM {polygons}
      WHERE type = 'frame'
    """)
    return sql()[0]

def calc(polygons):
    """Calculate the atlas height field."""
    LOGGER.info("Make local raster for Cherafir")
    pts = get_dimensions(polygons)
    partitions = get_partitions(polygons, [pts[0], pts[1], pts[2], pts[3]])
    dim_x = int((pts[2] - pts[0]) * TILE_NET_SIZE * SCALE * SCALE) + 1
    dim_y = int((pts[3] - pts[1]) * TILE_NET_SIZE * SCALE * SCALE) + 1
    field = numpy.full((dim_y, dim_x), NO_DATA, numpy.float32)
    LOGGER.debug("Raster dimensions %d x %d", dim_x, dim_y)
    geo_x = pts[0]
    ras_loc_x = 0
    while ras_loc_x < dim_x:
        LOGGER.debug("ras_loc_x = %d", ras_loc_x)
        geo_y = pts[1]
        ras_loc_y = 0
        while ras_loc_y < dim_y:
            field[ras_loc_y][ras_loc_x] = max(
                0, handle_partitions(polygons, partitions, [geo_x, geo_y])
            )
            geo_y += 1 / TILE_NET_SIZE / SCALE / SCALE
            ras_loc_y += 1
        geo_x += 1 / TILE_NET_SIZE / SCALE / SCALE
        ras_loc_x += 1
    return (pts[0], pts[1], dim_x, dim_y, field)

def modify(outpre, in_loc_tile, geo, in_loc_tile_dim, write_db=True):
    """Modify global rasters."""
    LOGGER.info("Embed into local raster")
    edge_idx = TILE_GROSS_SIZE - 1
    out_loc_tiles = {}
    out_dom_tiles = {}
    out_dom_dims = {}
    in_dom_tiles = {}
    geo_xy = [geo[0] - in_loc_tile_dim[0] / TILE_NET_SIZE / SCALE / SCALE, 0]
    ras_loc_xy = [0, 0]
    while ras_loc_xy[0] < 3 * in_loc_tile_dim[0]:
        LOGGER.debug("ras_loc_x = %d", ras_loc_xy[0])
        geo_xy[1] = geo[1] - in_loc_tile_dim[1] / TILE_NET_SIZE / SCALE / SCALE
        ras_loc_xy[1] = 0
        while ras_loc_xy[1] < 3 * in_loc_tile_dim[1]:
            out_loc_ida = get_rastered(geo_xy[0], geo_xy[1])
            out_loc_id = ".".join([str(p) for p in out_loc_ida[0:6]])
            in_ras_loc_x = min(max(0, ras_loc_xy[0] - in_loc_tile_dim[0]), in_loc_tile_dim[0] - 1)
            in_ras_loc_y = min(max(0, ras_loc_xy[1] - in_loc_tile_dim[1]), in_loc_tile_dim[1] - 1)
            deltax = abs(ras_loc_xy[0] - in_loc_tile_dim[0] - in_ras_loc_x) # dx <= dim0
            deltay = abs(ras_loc_xy[1] - in_loc_tile_dim[1] - in_ras_loc_y) # dy <= dim1
            alpha = get_alpha(deltax / in_loc_tile_dim[0], deltay / in_loc_tile_dim[1])
            if out_loc_id not in out_loc_tiles:
                LOGGER.info("need local %s", out_loc_id)
                out_loc_tiles[out_loc_id] = read_geotiff(out_loc_id, 1)
            value = in_loc_tile[in_ras_loc_y][in_ras_loc_x] * (1 - alpha) + \
                out_loc_tiles[out_loc_id][out_loc_ida[7]][out_loc_ida[6]] * alpha
            out_loc_tiles[out_loc_id][out_loc_ida[7]][out_loc_ida[6]] = value

            handle_local_neighbors(out_loc_tiles, out_loc_ida, edge_idx, value)

            out_dom_id = ".".join([str(p) for p in out_loc_ida[0:4]])
            if out_dom_id not in out_dom_tiles:
                LOGGER.info("need domain %s", out_dom_id)
                out_dom_tiles[out_dom_id] = read_geotiff(out_dom_id, 1)
                in_dom_tiles[out_dom_id] = numpy.full(
                    (TILE_NET_SIZE, TILE_NET_SIZE, SCALE, SCALE), NO_DATA, numpy.float32
                )
                out_dom_dims[out_dom_id] = [TILE_GROSS_SIZE, TILE_GROSS_SIZE, 0, 0]
            dom_y = out_loc_ida[5] * SCALE + int(out_loc_ida[7] / SCALE)
            dom_x = out_loc_ida[4] * SCALE + int(out_loc_ida[6] / SCALE)
            ras_dom_y = out_loc_ida[7] % SCALE
            ras_dom_x = out_loc_ida[6] % SCALE
            in_dom_tiles[out_dom_id][dom_y][dom_x][ras_dom_y][ras_dom_x] = value
            out_dom_dims[out_dom_id] = [
                min(out_dom_dims[out_dom_id][0], dom_y),
                min(out_dom_dims[out_dom_id][1], dom_x),
                max(out_dom_dims[out_dom_id][2], dom_y + 1),
                max(out_dom_dims[out_dom_id][3], dom_x + 1)
            ]

            geo_xy[1] += 1 / TILE_NET_SIZE / SCALE / SCALE
            ras_loc_xy[1] += 1
        geo_xy[0] += 1 / TILE_NET_SIZE / SCALE / SCALE
        ras_loc_xy[0] += 1

    embed_local(out_dom_tiles, out_dom_dims, in_dom_tiles, edge_idx)
    update_tiles(out_loc_tiles, out_dom_tiles, outpre, write_db)

def handle_local_neighbors(out_loc_tiles, out_loc_ida, edge_idx, value):
    """Handle local neighbors."""
    if out_loc_ida[7] == 0:
        lid = neighbor_id(Dir.DOWN, out_loc_ida[0:6])
        if lid not in out_loc_tiles:
            LOGGER.info("need down %s", lid)
            out_loc_tiles[lid] = read_geotiff(lid, 1)
        out_loc_tiles[lid][edge_idx][out_loc_ida[6]] = value
    if out_loc_ida[6] == 0:
        lid = neighbor_id(Dir.LEFT, out_loc_ida[0:6])
        if lid not in out_loc_tiles:
            LOGGER.info("need left %s", lid)
            out_loc_tiles[lid] = read_geotiff(lid, 1)
        out_loc_tiles[lid][out_loc_ida[7]][edge_idx] = value
    if out_loc_ida[7] == 0 and out_loc_ida[6] == 0:
        lid = neighbor_id(Dir.LEFT, out_loc_ida[0:6])
        lid = neighbor_id(Dir.DOWN, [int(x) for x in lid.split(".")])
        if lid not in out_loc_tiles:
            LOGGER.info("need down left %s", lid)
            out_loc_tiles[lid] = read_geotiff(lid, 1)
        out_loc_tiles[lid][edge_idx][edge_idx] = value

def embed_local(out_dom_tiles, out_dom_dims, in_dom_tiles, edge_idx):
    """Embed local raster into domain."""

    for out_dom_id in out_dom_tiles:
        LOGGER.info("Embed into domain raster %s", out_dom_id)
        for dom_y in range(out_dom_dims[out_dom_id][0], out_dom_dims[out_dom_id][2]):
            for dom_x in range(out_dom_dims[out_dom_id][1], out_dom_dims[out_dom_id][3]):
                embed_into_domain_tile(
                    (dom_x, dom_y), out_dom_tiles, out_dom_id, in_dom_tiles, edge_idx
                )

def embed_into_domain_tile(dom_xy, out_dom_tiles, out_dom_id, in_dom_tiles, edge_idx):
    """Embed into one domain tile."""
    sum_value = 0
    for ras_dom_y in range(SCALE):
        LOGGER.debug("ras_dom_y = %d", ras_dom_y)
        for ras_dom_x in range(SCALE):
            change = False
            value = in_dom_tiles[out_dom_id][dom_xy[1]][dom_xy[0]][ras_dom_y][ras_dom_x]
            if value != NO_DATA:
                change = True
                sum_value += value
            else:
                sum_value += out_dom_tiles[out_dom_id][dom_xy[1]][dom_xy[1]]
            if change:
                merge_value = int(sum_value / TILE_NET_SIZE)
                out_dom_tiles[out_dom_id][dom_xy[1]][dom_xy[0]] = merge_value

                if dom_xy[1] == 0:
                    did = neighbor_id(Dir.DOWN, [int(x) for x in out_dom_id.split(".")])
                    if did not in out_dom_tiles:
                        LOGGER.info("need down %s", did)
                        out_dom_tiles[did] = read_geotiff(did, 1)
                    out_dom_tiles[did][edge_idx][dom_xy[0]] = merge_value
                if dom_xy[0] == 0:
                    did = neighbor_id(Dir.LEFT, [int(x) for x in out_dom_id.split(".")])
                    if did not in out_dom_tiles:
                        LOGGER.info("need left %s", did)
                        out_dom_tiles[did] = read_geotiff(did, 1)
                    out_dom_tiles[did][dom_xy[1]][edge_idx] = merge_value
                if dom_xy[1] == 0 and dom_xy[0] == 0:
                    did = neighbor_id(Dir.LEFT, [int(x) for x in out_dom_id.split(".")])
                    did = neighbor_id(Dir.DOWN, [int(x) for x in did.split(".")])
                    if did not in out_dom_tiles:
                        LOGGER.info("need down left %s", did)
                        out_dom_tiles[did] = read_geotiff(did, 1)
                    out_dom_tiles[did][edge_idx][edge_idx] = merge_value

def update_tiles(out_loc_tiles, out_dom_tiles, outpre, write_db):
    """Update tiles."""
    for out_loc_id in out_loc_tiles:
        LOGGER.info("update local %s", out_loc_id)
        pts = out_loc_id.split(".")
        geo_pts = (
            int(pts[0]) + int(pts[2]) / SCALE + int(pts[4]) / SCALE / SCALE,
            int(pts[1]) + int(pts[3]) / SCALE + int(pts[5]) / SCALE / SCALE
        )
        write_geotiff((out_loc_tiles[out_loc_id],), out_loc_id, geo_pts, SCALE * SCALE)
        if write_db:
            write_sql(
                f"{outpre}_local_rasters", out_loc_tiles[out_loc_id],
                out_loc_id, geo_pts, SCALE * SCALE
            )

    for out_dom_id in out_dom_tiles:
        LOGGER.info("update domain %s", out_dom_id)
        pts = out_dom_id.split(".")
        geo_pts = (
            int(pts[0]) + int(pts[2]) / SCALE,
            int(pts[1]) + int(pts[3]) / SCALE
        )
        write_geotiff((out_dom_tiles[out_dom_id],), out_dom_id, geo_pts, SCALE)
        if write_db:
            write_sql(
                f"{outpre}_domain_rasters", out_dom_tiles[out_dom_id],
                out_dom_id, geo_pts, SCALE
            )

def get_rastered(geo_x, geo_y):
    """Get a representation in raster."""
    orast = [0, 0, 0, 0, 0, 0, 0, 0]
    orast[0] = int(geo_x + 360) - 360
    orast[1] = int(geo_y)
    orast[2] = int((geo_x - orast[0]) * SCALE)
    orast[3] = int((geo_y - orast[1]) * SCALE)
    orast[4] = int(((geo_x - orast[0]) * SCALE - orast[2]) * SCALE)
    orast[5] = int(((geo_y - orast[1]) * SCALE - orast[3]) * SCALE)
    orast[6] = int((((geo_x - orast[0]) * SCALE - orast[2]) * SCALE - orast[4]) * TILE_NET_SIZE)
    orast[7] = int((((geo_y - orast[1]) * SCALE - orast[3]) * SCALE - orast[5]) * TILE_NET_SIZE)
    return orast

def get_alpha(rdx, rdy):
    "Get smooth alpa as rdx or rdy -> 0, 1."""
    # dist must equal 0, when rdx and rdy = 0
    # dist must equal 1, when rdx or rdy = 1
    dist = 1 - (1 - rdx)*(1 - rdy)
    if dist < 1/4:
        return 2 * dist
    return 1 - 2 * (1 - math.sqrt(dist)) ** 2

def main(inpre, outpre):
    """Main method."""

    polygons = f"{inpre}_polygons"
    # Since this generation take a lot of time, we only do it, if we
    # do not find the file already.
    if not os.path.isfile("height_Cherafir.tif"):
        (geo_x, geo_y, dim_x, dim_y, field) = calc(polygons)
        write_dedicated_geotiff(field, (geo_x, geo_y), (dim_x, dim_y))
    else:
        (geo_x1, geo_y1, geo_x2, geo_y2) = get_dimensions(polygons)
        dim_x = int((geo_x2 - geo_x1) * TILE_NET_SIZE * SCALE * SCALE) + 1
        dim_y = int((geo_y2 - geo_y1) * TILE_NET_SIZE * SCALE * SCALE) + 1
        LOGGER.debug("Raster dimensions %d x %d", dim_x, dim_y)

    ifield = read_dedicated_geotiff(1)
    modify(outpre, ifield, (geo_x1, geo_y1), (dim_x, dim_y))

def tests():
    """Tests."""
    simple_tests()
    propagate_test()

def simple_tests():
    """Tests."""
    num_tests = 0

    num_tests += 1
    for i in range(100000):
        rast = get_rastered(i / TILE_NET_SIZE / SCALE / SCALE, 0)
        assert rast[6] + (rast[4] + (rast[2] + rast[0] * SCALE) * SCALE) * TILE_NET_SIZE == i

    num_tests += 1
    for i in range(100000):
        rast = get_rastered(0, i / TILE_NET_SIZE / SCALE / SCALE)
        assert rast[7] + (rast[5] + (rast[3] + rast[1] * SCALE) * SCALE) * TILE_NET_SIZE == i

    num_tests += 1
    dimx = 52
    dimy = 43
    for i in range(3*dimx-2):
        for j in range(0, 3*dimy-2):
            iras_x = min(max(0, i - dimx), dimx - 1)
            delta_x = abs(i - dimx - iras_x)
            iras_y = min(max(0, j - dimy), dimy - 1)
            delta_y = abs(j - dimy - iras_y)
            # Alpha is the factor for the old, 1 far out
            alpha = get_alpha(delta_x / dimx, delta_y / dimy)
            assert alpha <= 1
            assert alpha >= 0
            if i < 1 or j < 1 or i > 3*dimx-3 or j > 3*dimy-3:
                assert alpha > 0.99
            if dimx < i < 2*dimx and dimy < j < 2*dimy:
                assert alpha < 0.01
    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def propagate_test():
    """Local images influence domain."""
    # This test only works for SCALE = 16
    ifld = numpy.full((200, 100), 10000, numpy.float32) # x/y reversed
    ofld = numpy.full((257, 257), 0, numpy.float32)
    # 0.0.14.156 - 0.1.0.444
    geo_y = 0 + (0 + (15 + 100 / 256) / 16) / 16
    # 0.0.15.100 - 0.1.0.64
    geo_x = 0 + (0 + (15 + 200 / 256) / 16) / 16
    write_geotiff((ofld,), "0.0.0.0.15.14", (geo_x, geo_y), 256)
    write_geotiff((ofld,), "0.0.0.0.15.15", (geo_x, geo_y), 256)
    write_geotiff((ofld,), "0.0.0.1.15.0", (geo_x, geo_y), 256)
    write_geotiff((ofld,), "0.0.0.1.15.1", (geo_x, geo_y), 256)
    write_geotiff((ofld,), "0.0.1.0.0.14", (geo_x, geo_y), 256)
    write_geotiff((ofld,), "0.0.1.0.0.15", (geo_x, geo_y), 256)
    write_geotiff((ofld,), "0.0.1.1.0.0", (geo_x, geo_y), 256)
    write_geotiff((ofld,), "0.0.1.1.0.1", (geo_x, geo_y), 256)
    write_geotiff((ofld,), "0.0.0.0", (geo_x, geo_y), 16)
    write_geotiff((ofld,), "0.0.1.0", (geo_x, geo_y), 16)
    write_geotiff((ofld,), "0.0.0.1", (geo_x, geo_y), 16)
    write_geotiff((ofld,), "0.0.1.1", (geo_x, geo_y), 16)
    modify("", ifld, (geo_x, geo_y), (100, 200), False)

    propagate_test_local()
    propagate_test_domain()

def propagate_test_local():
    """Test local correctness."""
    num_tests = 0
    num_tests += 1
    ifld = read_geotiff("0.0.0.0.15.14", 1)
    check_field(lambda y, x: y < 157 or x < 100, ifld, 0)
    num_tests += 1
    ifld = read_geotiff("0.0.0.0.15.15", 1)
    check_field(lambda y, x: x < 100, ifld, 0)
    check_field(lambda y, x: y > 101 and x > 200, ifld, 10000)
    num_tests += 1
    ifld = read_geotiff("0.0.0.1.15.0", 1)
    check_field(lambda y, x: x < 100, ifld, 0)
    check_field(lambda y, x: y < 44 and x > 200, ifld, 10000)
    num_tests += 1
    ifld = read_geotiff("0.0.0.1.15.1", 1)
    check_field(lambda y, x: y > 244 or x < 100, ifld, 0)
    num_tests += 1
    ifld = read_geotiff("0.0.1.0.0.14", 1)
    check_field(lambda y, x: y < 157 or x > 144, ifld, 0)
    num_tests += 1
    ifld = read_geotiff("0.0.1.0.0.15", 1)
    check_field(lambda y, x: x > 144, ifld, 0)
    check_field(lambda y, x: y > 101 and x < 44, ifld, 10000)
    num_tests += 1
    ifld = read_geotiff("0.0.1.1.0.0", 1)
    check_field(lambda y, x: x > 144, ifld, 0)
    check_field(lambda y, x: y < 44 and x < 44, ifld, 10000)
    num_tests += 1
    ifld = read_geotiff("0.0.1.1.0.1", 1)
    check_field(lambda y, x: y > 244 or x > 144, ifld, 0)

    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def propagate_test_domain():
    """Test domain correctness."""
    num_tests = 0
    num_tests += 1
    ifld = read_geotiff("0.0.0.0", 1)
    check_field(lambda y, x: y < 14*16 + int(157/16) or x < 15*16 + int(100/16), ifld, 0)
    check_field(
        lambda y, x: y > 14*16 + int(357/16) + 1 and x > 15*16 + int(200/16) + 1, ifld, 10000
    )
    num_tests += 1
    ifld = read_geotiff("0.0.0.1", 1)
    check_field(lambda y, x: y > 0*16 + int(244/16) + 1 or x < 15*16 + int(100/16), ifld, 0)
    check_field(lambda y, x: y < 0*16 + int(44/16) and x > 15*16 + int(200/16) + 1, ifld, 10000)
    num_tests += 1
    ifld = read_geotiff("0.0.1.0", 1)
    check_field(lambda y, x: y < 14*16 + int(157/16) or x > 0*16 + int(144/16) + 1, ifld, 0)
    check_field(lambda y, x: y > 14*16 + int(357/16) + 1 and x < 0*16 + int(44/16), ifld, 10000)
    num_tests += 1
    ifld = read_geotiff("0.0.1.1", 1)
    check_field(lambda y, x: y > 0*16 + int(244/16) + 1 or x > 0*16 + int(144/16) + 1, ifld, 0)
    check_field(lambda y, x: y < 0*16 + int(44/16) and x < 0*16 + int(44/16), ifld, 10000)

    print(f"> {inspect.stack()[0][3]}: {num_tests} tests passed")

def check_field(func, fld, value):
    """Check the whole field"""
    for i_y in range(TILE_GROSS_SIZE):
        for i_x in range(TILE_GROSS_SIZE):
            if func(i_y, i_x):
                assert fld[i_y][i_x] == value
