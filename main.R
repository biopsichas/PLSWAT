## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## A) SETUP ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### Connect to databases, load functions and packages -----
## *****************************************************************************

source("connect.R")  # loads all packages including bit64

## Get SWAT LT info
lt_info <- get_db_info(lt_con)

## Get SWAT PL info
pl_info <- get_db_info(pl_con)

# vacum_db(pl_con) ## DANGER: wipes the entire database

data_path <- "Data/"

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## B) CATCHMENTS & DRAINAGE NETWORK ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### B.1 catchments.catchments -----
## *****************************************************************************

catchments_pl <- st_read(paste0(data_path, "Catchments/WatershedsPL_corrected2.shp"),
                         quiet = TRUE) |>
  st_transform(2180) |>
  rename(lakegid         = lakeid,
         kadastroid_lake = kadastro_1) |>
  mutate(catchmentid  = as.integer64(id),
         type         = as.integer64(type),
         segmentid    = as.integer64(segmentid),
         flowto       = as.integer64(flowto),
         segmentto    = as.integer64(segmentto),
         outletid     = as.integer64(outletid),
         inletid      = as.integer64(NA),
         wbriver_code = NA_character_,
         wlake_wb     = NA_character_,
         shape        = geometry,
         x   = st_coordinates(st_centroid(geometry))[, 1],
         y   = st_coordinates(st_centroid(geometry))[, 2],
         lon = st_coordinates(st_transform(st_centroid(geometry), 4326))[, 1],
         lat = st_coordinates(st_transform(st_centroid(geometry), 4326))[, 2],
         area = st_area(geometry) |> as.numeric()) |>
  sf::st_drop_geometry() |>
  st_set_geometry("shape") |>
  select(all_of(c(
    "catchmentid", "shape", "type", "segmentid", "lakegid", "kadastroid",
    "kadastroid_lake", "flowto", "segmentto", "outletid", "addedarea",
    "inflowarea", "wbriver_code", "wlake_wb", "inletid", "x", "y",
    "lon", "lat", "area"
  )))

## Remap original (large) IDs to compact sequential IDs
all_ids    <- unique(catchments_pl$catchmentid) |> sort()
lookup_tbl <- tibble(old_id = c(all_ids, -1),
                     new_id = c(seq_along(all_ids), -1))

id_cols <- c("catchmentid", "segmentid", "flowto", "segmentto")
catchments_pl <- catchments_pl |>
  mutate(across(all_of(id_cols), ~ as.integer64(replace_with_lookup(.x))))

table_constraint <- "
  catchmentid BIGINT PRIMARY KEY,
  shape geometry(MultiPolygon, 2180),
  type BIGINT,
  segmentid BIGINT,
  lakegid TEXT,
  kadastroid TEXT,
  kadastroid_lake TEXT,
  flowto BIGINT,
  segmentto BIGINT,
  outletid BIGINT,
  addedarea DOUBLE PRECISION,
  inflowarea DOUBLE PRECISION,
  wbriver_code TEXT,
  wlake_wb TEXT,
  inletid BIGINT,
  x DOUBLE PRECISION,
  y DOUBLE PRECISION,
  lon DOUBLE PRECISION,
  lat DOUBLE PRECISION,
  area DOUBLE PRECISION
"
write_in_table(pl_con, "catchments", "catchments", catchments_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

### B.2 catchments.riversegments -----
## *****************************************************************************

rivers_pl <- st_read(paste0(data_path, "Catchments/RiversPLcorrected.shp"),
                     quiet = TRUE) |>
  st_transform(2180) |>
  rename(segmentid       = id,
         flowto          = RiverTo,
         shape           = geometry,
         skip_catchment  = skip_catch,
         length          = SHAPE_Leng,
         kadastroid_lake = kadastro_1) |>
  mutate(nodefrom       = as.integer(segmentid),
         nodeto         = as.integer(flowto),
         segmentid      = as.integer64(segmentid),
         flowto         = as.integer64(flowto),
         skip_catchment = as.logical(skip_catchment),
         kadastroid     = NA_character_,
         wbriver_code   = NA_character_) |>
  select(any_of(c(
    "segmentid", "flowto", "shape", "skip_catchment", "kadastroid",
    "kadastroid_lake", "wbriver_code", "wlake_wb", "length", "nodefrom", "nodeto"
  )))

id_cols   <- c("segmentid", "flowto", "nodefrom", "nodeto")
rivers_pl <- rivers_pl |>
  mutate(across(all_of(id_cols), ~ replace_with_lookup(.x))) |>
  mutate(across(all_of(c("segmentid", "flowto")), ~ as.integer64(.x)))

table_constraint <- "
  segmentid BIGINT PRIMARY KEY,
  flowto BIGINT,
  shape geometry(MultiLineString, 2180),
  skip_catchment BOOLEAN,
  kadastroid TEXT,
  kadastroid_lake TEXT,
  wbriver_code TEXT,
  wlake_wb TEXT,
  length DOUBLE PRECISION,
  nodefrom BIGINT,
  nodeto BIGINT
"
write_in_table(pl_con, "catchments", "riversegments", rivers_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

### B.3 catchments.outlets -----
## *****************************************************************************

outlet_pl <- read.csv(paste0(data_path, "Catchments/outlets.csv"),
                      header = FALSE) |>
  `names<-`(c("index", "id", "outlettype", "outletname")) |>
  mutate(index      = as.integer64(index),
         id         = as.integer64(id),
         outlettype = as.integer64(outlettype))

table_constraint <- "
  index BIGINT,
  id BIGINT PRIMARY KEY,
  outlettype BIGINT,
  outletname TEXT
"

write_in_table(pl_con, "catchments", "outlets", outlet_pl,
               table_constraint = table_constraint)

### B.4 catchments.watersheds -----
## *****************************************************************************

watersheds_pl <- read.csv(paste0(data_path, "Catchments/watersheds.csv"),
                          header = FALSE) |>
  `names<-`(c("watershedid", "basinname", "watershedname", "composite")) |>
  mutate(watershedid = as.integer64(watershedid))

table_constraint <- "
  watershedid BIGINT PRIMARY KEY,
  basinname TEXT,
  watershedname TEXT,
  composite TEXT
"
write_in_table(pl_con, "catchments", "watersheds", watersheds_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

### B.5 catchments.catchm_wshed -----
## *****************************************************************************

catchm_wshed_pl <- read.csv(paste0(data_path, "Catchments/catchm_wshed.csv"),
                            header = FALSE) |>
  `names<-`(c("catchmentid", "wshid")) |>
  mutate(catchmentid = as.integer64(catchmentid),
         watershedid = as.integer64(wshid)) |>
  select(-wshid) |>
  mutate(across(all_of("catchmentid"), ~ as.integer64(replace_with_lookup(.x))))

table_constraint <- "
  catchmentid BIGINT,
  watershedid BIGINT
"
write_in_table(pl_con, "catchments", "catchm_wshed", catchm_wshed_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

### B.6 catchments.watertransfer -----
## *****************************************************************************

transfer_pl <- data.frame(
  id         = integer64(0),
  name       = character(0),
  outletid   = integer64(0),
  flowto     = integer64(0),
  multiplier = numeric(0)
)

table_constraint <- "
  id BIGINT PRIMARY KEY,
  name TEXT,
  outletid BIGINT,
  flowto BIGINT,
  multiplier DOUBLE PRECISION
"
write_in_table(pl_con, "catchments", "watertransfer", transfer_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## C) LAND USE ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### C.1 landuse.landuse_swat_raster_lookup -----
## Prerequisite: run preprocess.R section A to generate lu_recl.tif first.
## *****************************************************************************

lu_pl_lookup <- read.csv(paste0(data_path, "LU/lookup.csv"),
                         sep = ";", header = TRUE) |>
  rename(swatcode  = lu_SWATcode,
         raster_id = gridCode) |>
  select(swatcode, raster_id) |>
  mutate(swatcode  = toupper(swatcode),
         raster_id = as.integer64(raster_id))

lu_pl_lookup_new <- lu_pl_lookup |>
  distinct(swatcode) |>
  mutate(raster_id = as.integer64(seq_along(swatcode)))

table_constraint <- "
  swatcode TEXT,
  raster_id BIGINT
"
write_in_table(pl_con, "landuse", "landuse_swat_raster_lookup", lu_pl_lookup_new,
               overwrite = TRUE,
               table_constraint = table_constraint)

### C.2 landuse.landusegroup_raster_lookup -----
## Prerequisite: run preprocess.R section B to generate lu_group.tif first.
## *****************************************************************************

lu_pl_landusegroup_raster_lookup <- data.frame(
  luclass   = c("Agricultural", "Barren", "Forest", "Pasture",
                "Urban", "Water", "Wetland"),
  raster_id = 1:7
) |>
  mutate(raster_id = as.integer64(raster_id))

table_constraint <- "
  luclass TEXT,
  raster_id BIGINT
"

write_in_table(pl_con, "landuse", "landusegroup_raster_lookup",
               lu_pl_landusegroup_raster_lookup,
               table_constraint = table_constraint)

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## D) SOIL ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### D.1 soil.soil_swat_raster_lookup -----
## Prerequisite: run preprocess.R section C to generate Lookup_soil.csv first.
## *****************************************************************************

soil_pl_lookup <- read.csv(paste0(data_path, "soil/Lookup_soil.csv"),
                           header = TRUE) |>
  mutate(across(where(is.integer), as.numeric),
         id   = as.integer(id),
         snam = gsub("/", "-", snam))

soil_swat_raster_lookup_pl <- soil_pl_lookup |>
  rename(swatcode = snam, raster_id = id) |>
  mutate(raster_id = as.integer64(raster_id)) |>
  select(swatcode, raster_id)

table_constraint <- "
  swatcode TEXT,
  raster_id BIGINT
"
write_in_table(pl_con, "soil", "soil_swat_raster_lookup",
               soil_swat_raster_lookup_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

### D.2 swat2012.usersoilpl -----
## *****************************************************************************

## Fill missing values for the JEZ (lake) soil class
soil_pl_lookup[soil_pl_lookup$snam == "JEZ", c(
  "nlayers", "hydgrp", "anion_excl", "sol_zmx", "sol_crk",
  "sol_bd1",  "sol_z1",  "sol_awc1", "sol_cbn1", "sol_k1",  "clay1",  "sand1",
  "silt1",    "rock1",   "sol_alb1", "sol_ec1",  "usle_k1",
  "sol_bd2",  "sol_z2",  "sol_awc2", "sol_cbn2", "sol_k2",  "clay2",  "sand2",
  "silt2",    "rock2",   "sol_ec2",  "usle_k2",
  "sol_bd3",  "sol_z3",  "sol_awc3", "sol_cbn3", "sol_k3",  "clay3",  "sand3",
  "silt3",    "rock3",   "sol_ec3",  "usle_k3",
  "sol_no31", "sol_no32", "sol_no33",
  "sol_orgn1", "sol_orgn2", "sol_labp1", "sol_orgn3",
  "sol_labp2", "sol_labp3",
  "sol_orgp1", "sol_orgp2", "prerco_sub", "sol_orgp3",
  "sol_alb2", "sol_ph1", "sol_alb3"
)] <- list(
  3, "C", 0.5, 1359.744, 0.5,
  1.279544, 365.3619, 0.1360489, 3.799722, 131.5778, 15.07685, 57.36058,
  27.56257, 5.538032, 0.1414166, 0, 0.313336,
  1.307702, 925.4653, 0.1201969, 1.771131, 108.4053, 15.28346, 60.30565,
  24.41092, 5.642797, 0, 0.326817,
  1.201043, 1359.744, 0.1116929, 0.4014221, 75.38837, 15.69175, 52.47609,
  22.52983, 5.137738, 0, 0.3432196,
  12.39735, 4.677668, 2.612997,
  1239.744, 467.7761, 261.2997,
  89.91165, 240.161, 159.7698,
  344.6786, 240.161, 263.3669,
  10, 0.1414166, 5.238372, 0.1414166
)

table_constraint <- "
  nlayers BIGINT,
  snam TEXT,
  hydgrp TEXT,
  anion_excl DOUBLE PRECISION,
  sol_zmx DOUBLE PRECISION,
  sol_crk DOUBLE PRECISION,
  sol_bd1 DOUBLE PRECISION,
  sol_z1 DOUBLE PRECISION,
  sol_awc1 DOUBLE PRECISION,
  sol_cbn1 DOUBLE PRECISION,
  sol_k1 DOUBLE PRECISION,
  clay1 DOUBLE PRECISION,
  sand1 DOUBLE PRECISION,
  silt1 DOUBLE PRECISION,
  rock1 DOUBLE PRECISION,
  sol_alb1 DOUBLE PRECISION,
  sol_ec1 DOUBLE PRECISION,
  usle_k1 DOUBLE PRECISION,
  sol_bd2 DOUBLE PRECISION,
  sol_z2 DOUBLE PRECISION,
  sol_awc2 DOUBLE PRECISION,
  sol_cbn2 DOUBLE PRECISION,
  sol_k2 DOUBLE PRECISION,
  clay2 DOUBLE PRECISION,
  sand2 DOUBLE PRECISION,
  silt2 DOUBLE PRECISION,
  rock2 DOUBLE PRECISION,
  sol_ec2 DOUBLE PRECISION,
  usle_k2 DOUBLE PRECISION,
  sol_alb2 DOUBLE PRECISION,
  sol_bd3 DOUBLE PRECISION,
  sol_z3 DOUBLE PRECISION,
  sol_awc3 DOUBLE PRECISION,
  sol_cbn3 DOUBLE PRECISION,
  sol_k3 DOUBLE PRECISION,
  clay3 DOUBLE PRECISION,
  sand3 DOUBLE PRECISION,
  silt3 DOUBLE PRECISION,
  rock3 DOUBLE PRECISION,
  usle_k3 DOUBLE PRECISION,
  sol_alb3 DOUBLE PRECISION,
  sol_ec3 DOUBLE PRECISION,
  sol_no31 DOUBLE PRECISION,
  sol_no32 DOUBLE PRECISION,
  sol_no33 DOUBLE PRECISION,
  sol_orgn1 DOUBLE PRECISION,
  sol_orgn2 DOUBLE PRECISION,
  sol_labp1 DOUBLE PRECISION,
  sol_orgn3 DOUBLE PRECISION,
  sol_labp2 DOUBLE PRECISION,
  sol_labp3 DOUBLE PRECISION,
  sol_orgp1 DOUBLE PRECISION,
  sol_orgp2 DOUBLE PRECISION,
  prerco_sub DOUBLE PRECISION,
  sol_orgp3 DOUBLE PRECISION,
  sol_ph1 DOUBLE PRECISION,
  id INTEGER
"
write_in_table(pl_con, "swat2012", "usersoilpl", soil_pl_lookup,
               overwrite = TRUE,
               table_constraint = table_constraint)

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## E) SPATIAL REFERENCE LAYERS ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### E.1 mel_dr10lt.drainage_raster_lookup -----
## *****************************************************************************

drainage_raster_lookup_pl <- data.frame(
  gkodas    = c("hm0", "hm0g"),
  raster_id = 1:2
) |>
  mutate(raster_id = as.integer64(raster_id))

table_constraint <- "
  gkodas TEXT,
  raster_id BIGINT
"

write_in_table(pl_con, "mel_dr10lt", "drainage_raster_lookup",
               drainage_raster_lookup_pl,
               table_constraint = table_constraint)

### E.2 atm_deposition.atmdep2022 -----
## *****************************************************************************

gdf <- st_read(paste0(data_path, "AtmosphericDeposition/AtmDep2022.geojson")) |>
  st_transform(2180) |>
  mutate(oid   = row_number(),
         shape = geometry)
st_agr(gdf) <- "constant"
gdf <- gdf |>
  rename(nh4_dry    = NH4_dry,
         nh4_wet    = NH4_wet,
         no3_dry    = NO3_dry,
         no3_wet    = NO3_wet,
         shape_area = Shape_Area) |>
  sf::st_drop_geometry() |>
  st_set_geometry("shape") |>
  select(any_of(c("oid", "precipitation", "nh4_dry", "nh4_wet", "no3_dry",
                  "no3_wet", "shape_area", "shape")))

table_constraint <- "
  oid BIGINT PRIMARY KEY,
  precipitation DOUBLE PRECISION,
  nh4_dry DOUBLE PRECISION,
  nh4_wet DOUBLE PRECISION,
  no3_dry DOUBLE PRECISION,
  no3_wet DOUBLE PRECISION,
  shape_area DOUBLE PRECISION,
  shape geometry(Polygon, 2180)
"

write_in_table(pl_con, "atm_deposition", "atmdep2022", gdf,
               table_constraint = table_constraint)

### E.3 hru.buffzones_stat -----
## *****************************************************************************

gdf <- st_read(paste0(data_path, "BufferZones/bufferstrips.shp")) |>
  rename(catchmentid  = catchmenti,
         shape_length = shape_leng) |>
  st_set_agr("constant") |>
  st_set_geometry("geometry") |>
  rename(shape = geometry) |>
  select(any_of(c("catchmentid", "shape", "shape_area", "shape_length")))

table_constraint <- "
  catchmentid BIGINT PRIMARY KEY,
  shape_area DOUBLE PRECISION,
  shape_length DOUBLE PRECISION,
  shape geometry(MultiPolygon, 2180)
"
write_in_table(pl_con, "hru", "buffzones_stat", gdf,
               overwrite = TRUE,
               table_constraint = table_constraint)

### E.4 hru.node_elevation -----
## *****************************************************************************

gdf <- st_read(paste0(data_path, "HRU/node_elevation.shp")) |>
  mutate(node_id = as.integer64(node_id)) |>
  st_set_geometry("shape") |>
  select(any_of(c("node_id", "shape", "from_dem")))

table_constraint <- "
  node_id BIGINT,
  from_dem DOUBLE PRECISION,
  shape geometry(Point, 2180)
"

write_in_table(pl_con, "hru", "node_elevation", gdf,
               table_constraint = table_constraint)

### E.5 counties.counties_raster_lookup -----
## *****************************************************************************

gdf <- st_read(paste0(data_path, "Counties/counties.shp")) |>
  mutate(kodas     = as.character(kodas),
         raster_id = as.integer64(raster_id)) |>
  st_drop_geometry() |>
  select(any_of(c("kodas", "raster_id")))

table_constraint <- "
  kodas TEXT,
  raster_id BIGINT
"
write_in_table(pl_con, "counties", "counties_raster_lookup", gdf,
               overwrite = TRUE,
               table_constraint = table_constraint)

### E.6 counties.counties -----
## *****************************************************************************

gdf <- st_read(paste0(data_path, "Counties/counties.shp")) |>
  mutate(kodas = as.character(kodas)) |>
  rename(gid = raster_id) |>
  st_set_geometry("shape") |>
  select(gid, kodas, shape)

table_constraint <- "
  gid BIGINT PRIMARY KEY,
  kodas TEXT,
  shape geometry(MultiPolygon, 2180)
"
write_in_table(pl_con, "counties", "counties", gdf,
               overwrite = TRUE,
               table_constraint = table_constraint)

### E.7 bufferstrips.polygons -----
## *****************************************************************************

gdf <- st_read(paste0(data_path, "BufferZones/bufferstrips.shp")) |>
  rename(catchmentid  = catchmenti,
         shape_length = shape_leng) |>
  st_set_agr("constant") |>
  st_set_geometry("geometry") |>
  rename(shape = geometry) |>
  select(c("catchmentid", "shape", "shape_area", "shape_length"))

table_constraint <- "
  catchmentid BIGINT PRIMARY KEY,
  shape_area DOUBLE PRECISION,
  shape_length DOUBLE PRECISION,
  shape geometry(MultiPolygon, 2180)
"

write_in_table(pl_con, "bufferstrips", "polygons", gdf,
               table_constraint = table_constraint)

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## F) PLANTS & FERTILIZATION ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### F.1 fert.plant_data -----
## *****************************************************************************

plant_data_lt <- load_table(lt_con, "fert", "plant_data")

table_constraint <- "
  id INTEGER PRIMARY KEY,
  swat_id VARCHAR(10),
  plant_name VARCHAR(255),
  method NUMERIC,
  std_yield DOUBLE PRECISION,
  n_demand DOUBLE PRECISION,
  p_demand DOUBLE PRECISION,
  preplant_n DOUBLE PRECISION,
  preplant_p DOUBLE PRECISION
"

write_in_table(pl_con, "fert", "plant_data", plant_data_lt,
               table_constraint = table_constraint)

### F.2 fert.plants_luclass -----
## *****************************************************************************

plants_luclass_lt <- load_table(lt_con, "fert", "plants_luclass")

table_constraint <- "
  id INTEGER PRIMARY KEY,
  swat_id VARCHAR(10),
  luclass VARCHAR(100),
  phuinitial DOUBLE PRECISION,
  plantcode VARCHAR(50)
"
write_in_table(pl_con, "fert", "plants_luclass", plants_luclass_lt,
               overwrite = TRUE,
               table_constraint = table_constraint)

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## G) HRU, RIVERS & OBSERVATIONS ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### G.1 hru.lakesreservoirs -----
## *****************************************************************************

lakesreservoirs_pl <- st_read(paste0(data_path, "Lakes/lakesReserv.shp")) |>
  st_transform(2180) |>
  rename(shape      = geometry,
         shape_area = Shape_Area) |>
  mutate(lakes_reserv_id = row_number()) |>
  st_join(catchments_pl |> select(catchmentid),
          join = st_intersects, left = TRUE) |>
  group_by(lakes_reserv_id) |> slice(1) |> ungroup() |>
  filter(!is.na(catchmentid)) |>
  st_join(rivers_pl |> select(segmentid),
          join = st_intersects, left = TRUE) |>
  group_by(lakes_reserv_id) |> slice(1) |> ungroup() |>
  mutate(vnpl = snpl * 10 * gylis) |>
  select(lakes_reserv_id, catchmentid, shape, snpl, savl, vnpl, vavl,
         gylis, totarea, shape_area, segmentid) |>
  mutate(across(c("catchmentid", "segmentid"), as.integer64))

table_constraint <- "
  lakes_reserv_id INTEGER PRIMARY KEY,
  catchmentid BIGINT,
  shape geometry(MultiPolygon, 2180),
  snpl DOUBLE PRECISION,
  savl DOUBLE PRECISION,
  vnpl DOUBLE PRECISION,
  vavl DOUBLE PRECISION,
  gylis DOUBLE PRECISION,
  totarea DOUBLE PRECISION,
  shape_area DOUBLE PRECISION,
  segmentid BIGINT
"

write_in_table(pl_con, "hru", "lakesreservoirs", lakesreservoirs_pl,
               table_constraint = table_constraint)

### G.2 hru.precip_by_catch -----
## *****************************************************************************

pcp_rast           <- rast(paste0(data_path, "Meteo/pcp_avg1997_2020.tif"))
catchments_pl_proj <- st_transform(catchments_pl, crs(pcp_rast))

precip_by_catch_pl <- exact_extract(
  pcp_rast,
  catchments_pl_proj,
  fun         = c("count", "mean"),
  append_cols = "catchmentid"
) |>
  mutate(raster_id = row_number()) |>
  select(catchmentid, raster_id, count, mean) |>
  mutate(raster_id = as.integer64(raster_id),
         count     = as.integer(count))

table_constraint <- "
  catchmentid BIGINT,
  raster_id BIGINT PRIMARY KEY,
  count BIGINT,
  mean DOUBLE PRECISION
"
write_in_table(pl_con, "hru", "precip_by_catch", precip_by_catch_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

### G.3 rivers.gri_water_catchments -----
## *****************************************************************************

gri_water_catchments_pl <- data.frame(
  catchmentid = integer64(0),
  segmentid   = integer64(0),
  shape       = character(0),
  area        = numeric(0),
  perimeter   = numeric(0),
  width       = numeric(0),
  lwidth      = numeric(0)
)

table_constraint <- "
  catchmentid BIGINT PRIMARY KEY,
  segmentid BIGINT,
  shape GEOMETRY(POINT, 2180),
  area DOUBLE PRECISION,
  perimeter DOUBLE PRECISION,
  width DOUBLE PRECISION,
  lwidth DOUBLE PRECISION
"

write_in_table(pl_con, "rivers", "gri_water_catchments", gri_water_catchments_pl,
               table_constraint = table_constraint)

### G.4 rivers.segment_depth -----
## *****************************************************************************

segment_depth_pl <- data.frame(
  count       = numeric(0),
  mean        = numeric(0),
  std         = numeric(0),
  min         = numeric(0),
  max         = numeric(0),
  raster_id   = integer(0),
  catchmentid = integer64(0)
)

table_constraint <- "
  count DOUBLE PRECISION,
  mean DOUBLE PRECISION,
  std DOUBLE PRECISION,
  min DOUBLE PRECISION,
  max DOUBLE PRECISION,
  raster_id INTEGER,
  catchmentid BIGINT
"
write_in_table(pl_con, "rivers", "segment_depth", segment_depth_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

### G.5 rivers.segmentmanningcoef -----
## *****************************************************************************

segmentmanningcoef_pl <- data.frame(
  catchmentid = integer64(0),
  segmentid   = integer64(0),
  avg_mann    = numeric(0),
  length      = numeric(0),
  n           = numeric(0),
  shape       = character(0),
  rel_length  = numeric(0)
)

table_constraint <- "
  catchmentid BIGINT,
  segmentid BIGINT,
  avg_mann DOUBLE PRECISION,
  length DOUBLE PRECISION,
  n DOUBLE PRECISION,
  shape GEOMETRY(MULTILINESTRING, 2180),
  rel_length DOUBLE PRECISION
"
write_in_table(pl_con, "rivers", "segmentmanningcoef", segmentmanningcoef_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

### G.6 obs.statpcp -----
## *****************************************************************************

## Compute mean annual precipitation per station from the weather data
## (txt must have been built in section 39 — ensure that section ran first)
annual_pcp <- txt |>
  filter(!is.na(PCP)) |>
  mutate(year = format(DATE, "%Y"),
         ID   = as.integer(sub("ID", "", Station))) |>
  group_by(ID, year) |>
  summarise(annual = sum(PCP, na.rm = TRUE), .groups = "drop") |>
  group_by(ID) |>
  summarise(precip = round(mean(annual), 2), .groups = "drop")

statpcp_pl <- sta |>
  arrange(ID) |>
  left_join(annual_pcp, by = "ID") |>
  mutate(
    ogc_fid    = row_number(),
    join_count = 1L,
    target_fid = row_number() - 1L,
    statid     = row_number(),
    statname   = Name,
    id         = row_number(),
    name       = sprintf("pcp%02d", row_number()),
    elevation  = 0.0,
    xpr        = Lon,
    ypr        = Lat
  ) |>
  select(ogc_fid, join_count, target_fid, statid, statname,
         precip, id, name, xpr, ypr, elevation)

table_constraint <- "
  ogc_fid INTEGER PRIMARY KEY,
  join_count INTEGER,
  target_fid INTEGER,
  statid INTEGER,
  statname VARCHAR(100),
  precip DOUBLE PRECISION,
  id INTEGER,
  name VARCHAR(50),
  elevation DOUBLE PRECISION,
  xpr DOUBLE PRECISION,
  ypr DOUBLE PRECISION
"
write_in_table(pl_con, "obs", "statpcp", statpcp_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

### G.7 hru.catchments_regions -----
## *****************************************************************************

catchments_regions_pl <- data.frame(
  catchmentid = integer64(0),
  code        = character(0),
  wshcode     = character(0)
)

table_constraint <- "
  catchmentid BIGINT PRIMARY KEY,
  code VARCHAR(50),
  wshcode VARCHAR(50)
"

write_in_table(pl_con, "hru", "catchments_regions", catchments_regions_pl,
               table_constraint = table_constraint)

### G.8 point_sources_zero.ps_catchment -----
## *****************************************************************************

point_sources_pl <- data.frame(
  psid        = integer64(0),
  catchmentid = integer64(0),
  psname      = character(0),
  shape       = structure(character(0), class = "pq_geometry")
)

table_constraint <- "
  psid BIGINT PRIMARY KEY,
  catchmentid BIGINT,
  psname TEXT,
  shape GEOMETRY(POINT, 2180)
"

write_in_table(pl_con, "point_sources_zero", "ps_catchment", point_sources_pl,
               table_constraint = table_constraint)

### G.9 point_sources_zero.small_catch -----
## *****************************************************************************

small_catch_pl <- data.frame(
  id            = integer64(0),
  year          = integer64(0),
  name          = character(0),
  type          = integer64(0),
  nutrient      = character(0),
  concentration = numeric(0),
  unit          = character(0),
  discharge     = numeric(0),
  y             = numeric(0),
  x             = numeric(0),
  catchmentid   = integer64(0),
  shape         = structure(character(0), class = "pq_geometry")
)

table_constraint <- "
  id BIGINT PRIMARY KEY,
  year BIGINT,
  name TEXT,
  type BIGINT,
  nutrient TEXT,
  concentration DOUBLE PRECISION,
  unit TEXT,
  discharge DOUBLE PRECISION,
  y DOUBLE PRECISION,
  x DOUBLE PRECISION,
  catchmentid BIGINT,
  shape GEOMETRY(POINT, 2180)
"
write_in_table(pl_con, "point_sources_zero", "small_catch", small_catch_pl,
               overwrite = TRUE,
               table_constraint = table_constraint)

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## H) MANAGEMENT & LAND USE PARAMETERS  ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### H.1 management.livestock_data -----
## Reads lu_group.tif (7-class land use group raster).
## *****************************************************************************

## Prepared by preprocess.R section C1 → Counties/livestock_data.csv
livestock_data_pl <- read.csv(paste0(data_path, "Counties/livestock_data.csv"))

table_constraint <- "
  kodas BIGINT PRIMARY KEY,
  livestock_units DOUBLE PRECISION,
  agricultural_area DOUBLE PRECISION
"

write_in_table(pl_con, "management", "livestock_data", livestock_data_pl,
               table_constraint = table_constraint)

### H.2 management.yield_data ------
## *****************************************************************************

management.yield_data_v2025        <- load_table(lt_con, "management", "yield_data_v2025")
landuse.landuse_swat_raster_lookup <- load_table(pl_con, "landuse", "landuse_swat_raster_lookup")

plant_yields <- management.yield_data_v2025 |>
  select(-kodas) |>
  group_by(swat_id) |>
  slice_head(n = 1) |>
  ungroup()

gdf <- st_read(paste0(data_path, "Counties/counties.shp")) |>
  mutate(kodas = as.character(kodas)) |>
  rename(gid = raster_id) |>
  st_set_geometry("shape") |>
  select(gid, kodas, shape)

plant_yields_pl <- gdf["kodas"] |>
  st_drop_geometry() |>
  cross_join(plant_yields)

table_constraint <- "
  kodas TEXT,
  swat_id TEXT,
  planned_yield DOUBLE PRECISION
"

write_in_table(pl_con, "management", "yield_data", plant_yields_pl,
               table_constraint = table_constraint)

### H.3 management.plantmng -----
## *****************************************************************************

management.plantmng <- load_table(lt_con, "management", "plantmng")

table_constraint <- "
  id BIGINT PRIMARY KEY,
  swat_id TEXT,
  opnpk DOUBLE PRECISION,
  optype TEXT,
  hu DOUBLE PRECISION,
  value DOUBLE PRECISION,
  value2 DOUBLE PRECISION,
  value_s TEXT
"

write_in_table(pl_con, "management", "plantmng", management.plantmng,
               overwrite = TRUE,
               table_constraint = table_constraint)

### H.4 hru.fertCoefByCatchm -----
## *****************************************************************************

catchmentdata.catchments_coarse <- load_table(pl_con, "catchments",
                                              "catchments_coarse",
                                              exclude_geom = TRUE)
df <- data.frame(catchmentid = catchmentdata.catchments_coarse$id,
                 fertcoeff   = 1)

table_constraint <- "
  catchmentid BIGINT PRIMARY KEY,
  fertcoeff DOUBLE PRECISION
"

write_in_table(pl_con, "hru", "fertcoefbycatchm", df,
               table_constraint = table_constraint)

### H.5 fert.forest_biomass -----
## *****************************************************************************

fert.forest_biomass <- load_table(lt_con, "fert", "forest_biomass")

table_constraint <- "
  id BIGINT PRIMARY KEY,
  swat_id TEXT,
  biomass DOUBLE PRECISION
"
write_in_table(pl_con, "fert", "forest_biomass", fert.forest_biomass,
               overwrite = TRUE,
               table_constraint = table_constraint)

### H.6 lup.lup_table -----
## Reads lu_group.tif (7-class land use group raster).
## *****************************************************************************

catchmentdata.catchments_coarse <- load_table(pl_con, "catchments", "catchments") |>
  fix_sf_geometry("shape", 2180, "Polygon")

lulc_raster    <- rast(paste0(data_path, "LU/lu_group.tif"))
extracted_data <- exact_extract(lulc_raster, catchmentdata.catchments_coarse,
                                include_cols = "catchmentid")

raster_summary <- bind_rows(extracted_data) |>
  group_by(catchmentid, value) |>
  summarise(area_pixels = sum(coverage_fraction, na.rm = TRUE),
            .groups = "drop") |>
  mutate(area_m2 = area_pixels * res(lulc_raster)[1] * res(lulc_raster)[2])

landusegroup_raster_lookup <- load_table(pl_con, "landuse",
                                         "landusegroup_raster_lookup")

lup.lup_table1_pl <- raster_summary |>
  left_join(
    landusegroup_raster_lookup |> mutate(raster_id = as.numeric(raster_id)),
    by = c("value" = "raster_id")
  ) |>
  mutate(luclass = tolower(luclass),
         luclass = ifelse(is.na(luclass), "barren", luclass)) |>
  select(catchmentid, luclass, area_m2) |>
  pivot_wider(id_cols     = catchmentid,
              names_from  = luclass,
              values_from = area_m2) |>
  select(c("catchmentid", "agricultural", "barren", "forest", "pasture",
           "urban", "water", "wetland"))

table_constraint <- "
  catchmentid BIGINT PRIMARY KEY,
  agricultural DOUBLE PRECISION,
  barren DOUBLE PRECISION,
  forest DOUBLE PRECISION,
  pasture DOUBLE PRECISION,
  urban DOUBLE PRECISION,
  water DOUBLE PRECISION,
  wetland DOUBLE PRECISION
"

write_in_table(pl_con, "lup", "lup_table1", lup.lup_table1_pl,
               table_constraint = table_constraint)
write_in_table(pl_con, "lup", "lup_table2", lup.lup_table1_pl,
               table_constraint = table_constraint)

### H.7 management.plant_plt -----
## *****************************************************************************

plant_plt <- load_table(lt_con, "management", "plant_plt")

table_constraint <- "
  index BIGINT PRIMARY KEY,
  id BIGINT,
  name TEXT,
  plnt_typ TEXT,
  gro_trig TEXT,
  nfix_co TEXT,
  days_mat DOUBLE PRECISION,
  bm_e DOUBLE PRECISION,
  harv_idx DOUBLE PRECISION,
  lai_pot DOUBLE PRECISION,
  frac_hu1 DOUBLE PRECISION,
  lai_max1 DOUBLE PRECISION,
  frac_hu2 DOUBLE PRECISION,
  lai_max2 DOUBLE PRECISION,
  hu_lai_decl DOUBLE PRECISION,
  dlai_rate DOUBLE PRECISION,
  can_ht_max DOUBLE PRECISION,
  rt_dp_max DOUBLE PRECISION,
  tmp_opt DOUBLE PRECISION,
  tmp_base BIGINT,
  frac_n_yld DOUBLE PRECISION,
  frac_p_yld DOUBLE PRECISION,
  frac_n_em DOUBLE PRECISION,
  frac_n_50 DOUBLE PRECISION,
  frac_n_mat DOUBLE PRECISION,
  frac_p_em DOUBLE PRECISION,
  frac_p_50 DOUBLE PRECISION,
  frac_p_mat DOUBLE PRECISION,
  harv_idx_ws DOUBLE PRECISION,
  usle_c_min DOUBLE PRECISION,
  stcon_max DOUBLE PRECISION,
  vpd DOUBLE PRECISION,
  frac_stcon DOUBLE PRECISION,
  ru_vpd DOUBLE PRECISION,
  co2_hi BIGINT,
  bm_e_hi DOUBLE PRECISION,
  plnt_decomp DOUBLE PRECISION,
  lai_min DOUBLE PRECISION,
  bm_tree_acc DOUBLE PRECISION,
  yrs_mat TEXT,
  bm_tree_max BIGINT,
  ext_co DOUBLE PRECISION,
  leaf_tov_mn DOUBLE PRECISION,
  leaf_tov_mx DOUBLE PRECISION,
  bm_dieoff DOUBLE PRECISION,
  rt_st_beg DOUBLE PRECISION,
  rt_st_end DOUBLE PRECISION,
  plnt_pop1 DOUBLE PRECISION,
  frac_lai1 DOUBLE PRECISION,
  plnt_pop2 DOUBLE PRECISION,
  frac_lai2 DOUBLE PRECISION,
  frac_sw_gro DOUBLE PRECISION,
  wnd_live DOUBLE PRECISION,
  wnd_dead DOUBLE PRECISION,
  wnd_flat DOUBLE PRECISION,
  description TEXT
"
write_in_table(pl_con, "management", "plant_plt", plant_plt,
               overwrite = TRUE,
               table_constraint = table_constraint)

### H.8 management.urban_urb -----
## *****************************************************************************

urban_urb <- load_table(lt_con, "management", "urban_urb")

table_constraint <- "
  index BIGINT PRIMARY KEY,
  id BIGINT,
  name TEXT,
  frac_imp DOUBLE PRECISION,
  frac_dc_imp DOUBLE PRECISION,
  curb_den DOUBLE PRECISION,
  urb_wash DOUBLE PRECISION,
  dirt_max DOUBLE PRECISION,
  t_halfmax DOUBLE PRECISION,
  conc_totn DOUBLE PRECISION,
  conc_totp DOUBLE PRECISION,
  conc_no3n DOUBLE PRECISION,
  urb_cn DOUBLE PRECISION,
  description TEXT
"

write_in_table(pl_con, "management", "urban_urb", urban_urb,
               table_constraint = table_constraint)
### H.9 management.cntable_lum -----
## *****************************************************************************

cntable_lum <- load_table(lt_con, "management", "cntable_lum")
cntable_lum[cntable_lum$name == "WATR", c("cn_a", "cn_b", "cn_c", "cn_d")] <- 98

table_constraint <- "
  index BIGINT PRIMARY KEY,
  id BIGINT,
  name TEXT,
  cn_a BIGINT,
  cn_b BIGINT,
  cn_c BIGINT,
  cn_d BIGINT,
  description TEXT,
  treat TEXT,
  cond_cov TEXT
"

write_in_table(pl_con, "management", "cntable_lum", cntable_lum,
               overwrite = TRUE,
               table_constraint = table_constraint)

### H.10 management.landuse_properties -----
## *****************************************************************************

landuse_properties <- load_table(lt_con, "management", "landuse_properties")

table_constraint <- "
  swat_id TEXT PRIMARY KEY,
  ov_mann_name TEXT,
  cons_prac_name TEXT
"

write_in_table(pl_con, "management", "landuse_properties", landuse_properties,
               table_constraint = table_constraint)

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## I) METEOROLOGY ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### I.1 Weather data (wgn.txt, wgn.sta generation) -----
## *****************************************************************************

## Prepared by preprocess.R section D1 → Meteo/meteo_lst.rds
meteo_lst <- readRDS(paste0(data_path, "Meteo/meteo_lst.rds"))
