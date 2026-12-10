## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## PREPROCESS.R — run once to generate derived files used by main.R
## These are NOT part of the regular database-population workflow.
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

source("connect.R")

data_path <- "Data/"

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## A) LAND USE ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### 1) Reclassify lu26codeSWAT5m.tif → lu_recl.tif -----
## *****************************************************************************
## Collapse 26 classes (with duplicates) to 23 unique sequential classes.

lu_pl_lookup <- read.csv(paste0(data_path, "LU/lookup.csv"), sep = ";", header = TRUE) |>
  rename(swatcode = lu_SWATcode, raster_id = gridCode) |>
  select(swatcode, raster_id) |>
  mutate(swatcode  = toupper(swatcode),
         raster_id = as.integer(raster_id))   # plain integer — NOT integer64

lu_pl_lookup_new <- lu_pl_lookup |>
  distinct(swatcode) |>
  mutate(raster_id = seq_along(swatcode))

reclass_tbl <- lu_pl_lookup |>
  left_join(lu_pl_lookup_new, by = "swatcode") |>
  select(swatcode, old = raster_id.x, new = raster_id.y)

# IMPORTANT: use as.integer(), never as.integer64() — integer64 columns
# reinterpret their raw 8-byte storage as double when passed to as.matrix(),
# producing garbage float values that silently break classify().
reclass_m <- matrix(
  c(as.integer(reclass_tbl$old), as.integer(reclass_tbl$new)),
  ncol = 2
)

r     <- rast(paste0(data_path, "LU/lu26codeSWAT5m.tif"))
r_new <- classify(r, reclass_m, others = NULL)

# Resample to match the system reference raster exactly (extent + resolution)
r_ref         <- rast(paste0(data_path, "Drainage/drainage.tif"))
r_new_aligned <- resample(r_new, r_ref, method = "near")  # nearest-neighbour for categorical

# Write as unsigned 8-bit integer — required by numba JIT functions downstream
writeRaster(r_new_aligned,
            paste0(data_path, "LU/lu_recl.tif"),
            datatype = "INT1U",
            overwrite = TRUE)

### 2) Generate lu_group.tif (23 classes → 7 broad groups) -----
## *****************************************************************************
## Group IDs match landusegroup_raster_lookup in main.R (section 8).

reclass_group <- matrix(c(
  #  from  to   swatcode  → group
  1,    1,   # AGRC      → Agricultural
  2,    4,   # BROS      → Pasture
  3,    4,   # WPAS      → Pasture
  4,    3,   # FRSD      → Forest
  5,    3,   # FRSE      → Forest
  6,    3,   # FRST      → Forest
  7,    1,   # ORCD      → Agricultural
  8,    5,   # URHD      → Urban
  9,    5,   # URLD      → Urban
  10,   5,   # URMD      → Urban
  11,   6,   # WATR      → Water
  12,   7,   # WETL      → Wetland
  13,   7,   # WETF      → Wetland
  14,   1,   # BARL      → Agricultural
  15,   1,   # BWHT      → Agricultural
  16,   1,   # CANP      → Agricultural
  17,   1,   # CORN      → Agricultural
  18,   1,   # PEAS      → Agricultural
  19,   1,   # OATS      → Agricultural
  20,   1,   # POTA      → Agricultural
  21,   1,   # RYE       → Agricultural
  22,   1,   # WTRC      → Agricultural
  23,   1    # WWHT      → Agricultural
), ncol = 2, byrow = TRUE)

r_new   <- rast(paste0(data_path, "LU/lu_recl.tif"))
r_group <- classify(r_new, reclass_group, others = NULL)

writeRaster(r_group,
            paste0(data_path, "LU/lu_group.tif"),
            datatype = "INT1U",
            overwrite = TRUE)

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## B) SOIL ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### 1) Rasterize soil polygons → soil100th_v1.tif + Lookup_soil.csv -----
## *****************************************************************************

library(readxl)

soil <- sf::read_sf(
  paste0(data_path, "Soil/soil100th_1_catchent/soil100th_1_catchent.shp")
) |>
  group_by(Aggreg1) |>
  summarise() |>
  arrange(Aggreg1) |>
  mutate(raster_id = row_number())

r_template    <- rast(paste0(data_path, "DEM/dem.tif"))
r_rasterized  <- rasterize(soil, r_template, field = "raster_id")
writeRaster(r_rasterized,
            paste0(data_path, "Soil/soil100th_v1.tif"),
            datatype = "INT1U",
            gdal     = c("COMPRESS=DEFLATE", "PREDICTOR=2"),
            overwrite = TRUE)

soil_link <- soil |>
  st_drop_geometry() |>
  rename(swatcode = Aggreg1)

soil_data <- readxl::read_excel(
  paste0(data_path, "Soil/soil100th_1_catchent/final_usersoil_PL.xlsx")
)

soil_lookup <- left_join(soil_link, soil_data, by = c("swatcode" = "snam")) |>
  rename(id = raster_id, snam = swatcode) |>
  select(all_of(c(
    "nlayers", "snam", "hydgrp", "anion_excl", "sol_zmx", "sol_crk",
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
    "sol_alb2", "sol_ph1", "id", "sol_alb3"
  ))) |>
  mutate(snam = ifelse(is.na(snam), "JEZ", snam)) |>
  mutate(across(where(is.integer), as.numeric))

write.csv(soil_lookup,
          paste0(data_path, "Soil/Lookup_soil.csv"),
          row.names = FALSE)

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## C) LIVESTOCK DATA ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### 1) Extract agricultural area by county → livestock_data.csv -----
## *****************************************************************************
## Uses lu_group.tif (group 1 = Agricultural). Saves CSV loaded by main.R s28.

gdf <- st_read(paste0(data_path, "Counties/counties.shp")) |>
  mutate(kodas     = as.character(kodas),
         raster_id = as.integer(raster_id))

lulc_raster    <- rast(paste0(data_path, "LU/lu_group.tif"))
extracted_data <- exact_extract(lulc_raster, gdf, include_cols = "kodas")

livestock_data_pl <- bind_rows(extracted_data) |>
  group_by(kodas, value) |>
  summarise(area_pixels = sum(coverage_fraction, na.rm = TRUE),
            .groups = "drop") |>
  filter(value == 1) |>
  mutate(agricultural_area = (area_pixels * res(lulc_raster)[1] *
                                res(lulc_raster)[2]) / 10000,
         livestock_units = 146.2 + (0.2101 * agricultural_area)) |>
  select(kodas, livestock_units, agricultural_area)

write.csv(livestock_data_pl,
          paste0(data_path, "Counties/livestock_data.csv"),
          row.names = FALSE)

## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>
## D) METEOROLOGY ----
## >>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>

### 1) Build meteo_lst, fill gaps, write WGN files -----
## *****************************************************************************
## Saves meteo_lst.rds (loaded by main.R s39) and writes wgn.sta / wgn.txt.

## Read station metadata
sta <- read.delim(paste0(data_path, "Meteo/weatherdata.sta"), sep = "\t")

stations_sf <- sta |>
  mutate(Elevation = 0) |>
  st_as_sf(coords = c("Lon", "Lat"), crs = 2180) |>
  mutate(ID = paste0("ID", ID))

## Read daily weather data (skip the units row)
txt <- read.delim(
  paste0(data_path, "Meteo/weatherdata.txt"),
  sep       = "\t",
  skip      = 1,
  col.names = c("Station", "DATE", "T", "TMP_MIN", "TMP_MAX",
                "PCP", "WNDSPD", "RELHUM", "SLR")
) |>
  mutate(DATE    = as.Date(DATE, format = "%Y.%m.%d"),
         RELHUM  = ifelse(RELHUM > 1, RELHUM / 100, RELHUM),
         Station = paste0("ID", Station)) |>
  select(-T)

## Build meteo_lst
vars <- c("TMP_MAX", "TMP_MIN", "PCP", "RELHUM", "WNDSPD", "SLR")

data_list <- split(txt, txt$Station) |>
  lapply(function(df_st) {
    var_list <- lapply(setNames(vars, vars), function(v) df_st[, c("DATE", v)])
    var_list[sapply(var_list, function(df) !all(is.na(df[[2]])))]
  })

meteo_lst  <- list(data = data_list, stations = stations_sf) |>
  fill_meteo_gaps()
wgn_result <- prepare_wgn(meteo_lst)

output_path <- paste0(data_path, "Meteo/")

## Write wgn.sta
wgn_result$wgn_st |>
  select(id = ID, name = NAME, lat = LAT, lon = LONG, elev = ELEVATION,
         rain_yrs = RAIN_YRS) |>
  mutate(name   = iconv(name, to = "ASCII//TRANSLIT"),
         id_num = as.integer(sub("ID", "", id))) |>
  arrange(id_num) |>
  select(-id_num) |>
  write.table(paste0(output_path, "wgn.sta"),
              sep = "\t", row.names = FALSE, quote = FALSE)

## Write wgn.txt
wgn_result$wgn_data |>
  select(-id) |>
  mutate(across(where(is.numeric), ~ round(.x, 2))) |>
  arrange(wgn_id) |>
  write.table(paste0(output_path, "wgn.txt"),
              sep = "\t", row.names = FALSE, quote = FALSE)

write_meteo_files(meteo_lst, output_path)

## Save meteo_lst for use in main.R (section 39)
saveRDS(meteo_lst, paste0(output_path, "meteo_lst.rds"))
