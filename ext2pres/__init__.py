#!/usr/bin/python
"""
Constructor artifact. See __main__.py for package docs.
"""
import os
import logging
from enum import Enum
import math
import numpy
import rasterio
import psycopg2

# Database connection
DBC = "user:password@dbname:localhost:25432"

# How many local pixels per domain pixel (squared) and how many domain
# pixels per atlas pixel (squared).  An atlas pixel is roughly
# (100/256)km, because 1 degree is roughly 100km.  For fractals we
# need powers of two. The relationship with SCALE is mandatory.
SCALE = 16
TILE_NET_SIZE = SCALE * SCALE
# Boundary is duplicated, i.e. ...0.256 = ...1.0
TILE_GROSS_SIZE = TILE_NET_SIZE + 1

# Treated as GeoTIF default value
NO_DATA = 32767 # GeoTIF default

CONNECT = psycopg2.connect(
    user=f"{DBC.split('@')[0].split(':')[0]}",
    password=f"{DBC.split('@')[0].split(':')[1]}",
    database=f"{DBC.split('@')[1].split(':')[0]}",
    host=f"{DBC.split('@')[1].split(':')[1]}",
    port=f"{DBC.split('@')[1].split(':')[2]}"
)

CURSOR = CONNECT.cursor()

LOGGER = logging.getLogger(__name__)

class Dir(Enum):
    """Direction."""
    LEFT = 1
    RIGHT = 2
    TOP = 3
    DOWN = 4

def sql(*args):
    """Shorthand for execute and fetchall."""
    if len(args) > 0:
        CURSOR.execute(args[0])
        return None
    return CURSOR.fetchall()

def calc_bary(hdpts, diam, deviation):
    """Calculate barycentric elevation in feet."""
    hsum = 0
    dsum = 0
    if diam > 0:
        # There is only the mesa boundary with diameter diam.  The
        # addition is bound by (1/2)/(1 + 1/2) = 1/3
        hsum = float(hdpts[0][0]) + 3*deviation*(hdpts[0][1]/diam) / (1 + hdpts[0][1]/diam)
        dsum = 1/hdpts[0][1]
    else:
        # SUM_i (hi/di) / SUM_j (1/dj)
        for hdj in hdpts:
            if float(hdj[1]) != 0:
                dsum += 1/float(hdj[1])
        for hdi in hdpts:
            if float(hdi[1]) != 0:
                hsum += float(hdi[0]) / float(hdi[1]) / dsum
            else:
                hsum = float(hdi[0])
                dsum = math.inf
                break
    return (hsum, 1/dsum)

def geo_delta(scale):
    """Get the delta for scale."""
    if scale == "atlas":
        return 1 / TILE_NET_SIZE
    if scale == "domain":
        return 1 / TILE_NET_SIZE / SCALE
    # "local"
    return 1 / TILE_NET_SIZE / TILE_NET_SIZE

def read_geotiff(tile_id, band):
    """Read the tile from GeoTIFF."""
    LOGGER.debug("Enter read %s band %s", f"height{tile_id}.tif", band)
    if not os.path.isfile(f"height{tile_id}.tif"):
        return None
    patch = rasterio.open(f"height{tile_id}.tif", mode="r")
    return numpy.asarray(patch.read(band))

def write_geotiff(field, tile_id, geo_pts, geo_scale):
    """Write the tile into a GeoTIFF."""
    LOGGER.debug("Enter write %s pts=%s scale=%s", f"height{tile_id}.tif", geo_pts, geo_scale)
    real_geo_scale = geo_scale * TILE_NET_SIZE
    patch = rasterio.open(
        f"height{tile_id}.tif", height=TILE_GROSS_SIZE, width=TILE_GROSS_SIZE,
        driver="GTiff", count=1, nodata=NO_DATA, dtype='int16', crs=None, mode="w",
        transform=rasterio.transform.Affine(
            1/real_geo_scale, 0, geo_pts[0], 0, 1/real_geo_scale, geo_pts[1], 0, 0, 1
        )
    )
    field[field is None] = NO_DATA
    patch.write(field, 1)

def write_sql(tile, field, tile_id, geo_pts, geo_scale):
    """Write the tile to Postgis."""
    field[field is None] = NO_DATA
    real_geo_scale = geo_scale * TILE_NET_SIZE
    sql(f"""
      INSERT INTO {tile} (id, raster)
      SELECT '{tile_id}',
        ST_SetValues(
          ST_AddBand(
            ST_MakeEmptyRaster(
              {TILE_GROSS_SIZE}, {TILE_GROSS_SIZE},
              {geo_pts[0]}, {geo_pts[1]}, {1 / real_geo_scale}, {1 / real_geo_scale},
              0, 0
            ),
            '16BSI'::TEXT, {NO_DATA}, {NO_DATA}
          ),
          1, 1, 1, ARRAY{numpy.array2string(field, separator=",", threshold=numpy.inf)}::double precision[][]
        )
      ON CONFLICT (id) DO UPDATE SET raster = EXCLUDED.raster
    """)

def read_sql(tile, tile_id, band):
    """Read the tile from Postgis."""
    sql(f"""
      SELECT ST_DumpValues(raster, {band})
      FROM {tile} WHERE id = '{tile_id}'
    """)
    result = sql()
    if len(result) < 1:
        return None
    return numpy.asarray(result[0][0])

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

# pylint: disable=locally-disabled,too-many-branches
def neighbor_id(direction: Dir, pts):
    """Generate neighbor id."""
    if isinstance(pts, str):
        pts = [int(p) for p in pts.split(".")]
    cut = (SCALE - 1, SCALE - 1)
    if direction == Dir.LEFT:
        delta = (0, 0, 0, 0, -1, 0)
        if len(pts) == 6 and pts[4] == 0 or \
           len(pts) == 4:
            delta = (0, 0, -1, 0, SCALE - 1, 0)
        if all(pts[2*i] == 0 for i in range(1, int(len(pts) / 2))):
            delta = (-1, 0, SCALE - 1, 0, SCALE - 1, 0)
    if direction == Dir.RIGHT:
        delta = (0, 0, 0, 0, 1, 0)
        if len(pts) == 6 and pts[4] == SCALE - 1 or \
           len(pts) == 4:
            delta = (0, 0, 1, 0, 1 - SCALE, 0)
        if all(pts[2*i] == cut[i - 1] for i in range(1, int(len(pts) / 2))):
            delta = (1, 0, 1 - SCALE, 0, 1 - SCALE, 0)
    if direction == Dir.DOWN:
        delta = (0, 0, 0, 0, 0, -1)
        if len(pts) == 6 and pts[5] == 0 or \
           len(pts) == 4:
            delta = (0, 0, 0, -1, 0, SCALE - 1)
        if all(pts[2*i + 1] == 0 for i in range(1, int(len(pts) / 2))):
            delta = (0, -1, 0, SCALE - 1, 0, SCALE - 1)
    if direction == Dir.TOP:
        delta = (0, 0, 0, 0, 0, 1)
        if len(pts) == 6 and pts[5] == SCALE - 1 or \
           len(pts) == 4:
            delta = (0, 0, 0, 1, 0, 1 - SCALE)
        if all(pts[2*i + 1] == cut[i - 1] for i in range(1, int(len(pts) / 2))):
            delta = (0, 1, 0, 1 - SCALE, 0, 1 - SCALE)
    rpts = [sum(direction) for direction in zip(pts, delta)]
    rpts[0] = (rpts[0] + 180) % 360 - 180
    return ".".join([str(direction) for direction in rpts])
