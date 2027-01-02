/**
 * Creating a sidebar enables you to:
 - create an ordered group of docs
 - render a sidebar for each doc of that group
 - provide next/previous navigation

 The sidebars can be generated from the filesystem, or explicitly defined here.

 Create as many sidebars as you want.
 */

// @ts-check

/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */
const sidebars = {
  // By default, Docusaurus generates a sidebar from the docs folder structure
  tutorialSidebar: [
    'intro',
    {
      type: 'category',
      label: 'Installation',
      collapsed: true,
      link: { type: 'doc', id: 'installation' },
      items: [
        'installation/dcs',
      ],
    },
    'quick-start',
    'databricks-spatial',
    'api/native-spatial-types',
    'serverless-and-memory',
    'versions',
    {
      type: 'category',
      label: 'Release Notes',
      collapsed: true,
      link: { type: 'doc', id: 'release-notes' },
      items: [
        {
          type: 'category',
          label: '0.6.2',
          collapsed: false,
          items: [
            'release-notes/0-6-2/new',
            'release-notes/0-6-2/changes',
            'release-notes/0-6-2/breaking',
          ],
        },
        {
          type: 'category',
          label: '0.6.1',
          collapsed: true,
          items: [
            'release-notes/0-6-1/new',
            'release-notes/0-6-1/changes',
            'release-notes/0-6-1/breaking',
          ],
        },
        {
          type: 'category',
          label: '0.6.0',
          collapsed: true,
          items: [
            'release-notes/0-6/new',
            'release-notes/0-6/changes',
            'release-notes/0-6/breaking',
            'migration-0-6',
          ],
        },
        'release-notes-0-5-and-earlier',
      ],
    },
    {
      type: 'category',
      label: 'Examples',
      collapsed: true,
      link: { type: 'doc', id: 'examples/overview' },
      items: [
        {
          type: 'category',
          label: 'Notebooks',
          collapsed: true,
          items: [
            'notebooks/strata',
            'notebooks/bigdata-formats',
            'notebooks/eo-series',
            'notebooks/xview',
            'notebooks/wireless-coverage',
            'notebooks/h3-rasterize',
            'notebooks/helios',
            'notebooks/orthomosaic',
            'notebooks/zarr-weather-features',
            'notebooks/zarr-size-ladder',
            'notebooks/data-cubes',
            'notebooks/tile-series',
            'notebooks/raster-genie',
            'notebooks/h3-pixels-crop-yield',
          ],
        },
        {
          type: 'category',
          label: 'Apps',
          collapsed: true,
          items: [
            'examples/strata-app',
          ],
        },
        'examples/uc-functions',
      ],
    },
    {
      type: 'category',
      label: 'Sample Data',
      collapsed: true,
      items: [
        'sample-data/overview',
        'sample-data/setup',
        'sample-data/vector-data',
        'sample-data/raster-data',
        'sample-data/additional',
        'sample-data/overture-downloader',
        'sample-data/naip-downloader',
        'sample-data/dem-downloader',
        'sample-data/tropomi-downloader',
        'sample-data/nasanex-downloader',
        'sample-data/emit-downloader',
        'sample-data/wells-downloader',
        'sample-data/fire-perimeter-downloader',
        'sample-data/worldpop-downloader',
        'sample-data/stage4-downloader',
        'sample-data/nclimgrid-downloader',
        'sample-data/gridmet-downloader',
        'sample-data/grace-da-downloader',
        'sample-data/hls-downloader',
        'sample-data/csb-downloader',
        'sample-data/arcgis-downloader',
        'sample-data/arco-era5-downloader',
        'sample-data/hrrr-zarr-downloader',
        'sample-data/eia-pipelines-downloader',
        'sample-data/ais-downloader',
        'sample-data/gefs-downloader',
      ],
    },
    {
      type: 'category',
      label: 'Ingestion Pipelines',
      collapsed: true,
      link: { type: 'doc', id: 'ingestion/overview' },
      items: [
        'ingestion/lakeflow-connector',
        'ingestion/lakeflow-sdp',
        'ingestion/auto-loader',
        'ingestion/read-paths',
      ],
    },
    {
      type: 'category',
      label: 'Readers & Writers',
      collapsed: true,
      link: { type: 'doc', id: 'readers-writers' },
      items: [
        'choosing-a-format',
        'common-functions',
        {
          type: 'category',
          label: 'GDAL drivers as provided',
          collapsed: true,
          link: { type: 'doc', id: 'gdal-drivers' },
          items: ['gdal-drivers/vector', 'gdal-drivers/raster', 'gdal-drivers/other'],
        },
        {
          type: 'category',
          label: 'Readers',
          collapsed: true,
          items: [
            'readers/overview',
            { type: 'category', label: 'General', collapsed: true, items: ['readers/raster', 'readers/vector'] },
            { type: 'category', label: 'Named', collapsed: true, items: ['readers/geotiff', 'readers/cog', 'readers/netcdf', { type: 'ref', id: 'readers/zarr', label: 'Zarr' }, 'readers/geoparquet', 'readers/pmtiles', 'readers/shapefile', 'readers/geojson', 'readers/geopackage', 'readers/filegdb', 'readers/lidar', 'readers/exif'] },
            'readers/file',
          ],
        },
        {
          type: 'category',
          label: 'Writers',
          collapsed: true,
          items: [
            'writers/overview',
            { type: 'category', label: 'General', collapsed: true, items: ['writers/raster', 'writers/vector'] },
            { type: 'category', label: 'Named', collapsed: true, items: ['writers/geotiff', 'writers/cog', 'writers/netcdf', { type: 'ref', id: 'writers/zarr', label: 'Zarr' }, 'writers/geoparquet', 'writers/lidar', 'writers/pmtiles', 'writers/xyz-folder', 'writers/tile-series', 'writers/tile-tables', 'writers/terrain-tiles', 'writers/shapefile', 'writers/geojson', 'writers/geojsonl', 'writers/geopackage', 'writers/filegdb'] },
            'writers/file',
          ],
        },
      ],
    },
    {
      type: 'category',
      label: 'Data Cubes',
      collapsed: true,
      link: { type: 'doc', id: 'data-cubes' },
      items: [
        'readers/zarr',
        'writers/zarr',
        { type: 'ref', id: 'readers/netcdf', label: 'NetCDF reader' },
        { type: 'ref', id: 'writers/tile-series', label: 'Tile series' },
        {
          type: 'category',
          label: 'Zarr functions',
          collapsed: true,
          link: { type: 'doc', id: 'api/zarr-functions' },
          items: [
            'api/zarr-stores',
            'api/zarr-registered-stores',
            'api/zarr-transactions',
            'api/zarr-versions',
            'api/zarr-lifecycle',
            'api/zarr-performance',
            'api/zarr-pyramids',
            'api/zarr-sampling',
          ],
        },
        { type: 'ref', id: 'notebooks/zarr-weather-features', label: 'Zarr weather features notebook' },
        { type: 'ref', id: 'notebooks/zarr-size-ladder', label: 'Zarr size ladder notebook' },
        { type: 'ref', id: 'notebooks/data-cubes', label: 'Data cubes notebooks' },
      ],
    },
    {
      type: 'category',
      label: 'Big Data Formats',
      collapsed: true,
      link: { type: 'doc', id: 'formats/overview' },
      items: [
        'formats/parquet',
        'formats/delta-lake',
        'formats/iceberg',
        'formats/spatial-types-and-parquet',
      ],
    },
    {
      type: 'category',
      label: 'Functions',
      collapsed: true,
      items: [
        'api/overview',
        'api/execution-tiers',
        'api/jar-functions',
        'api/coordinate-reference-systems',
        'api/error-handling',
        'api/progress',
        'api/language-bindings',
        'api/availability',
        'api/uc-functions',
        {
          type: 'category',
          label: 'RasterX',
          collapsed: true,
          link: { type: 'doc', id: 'api/raster-functions' },
          items: [
            'api/tile-structure',
            'api/rasterio-distributed',
            'api/large-rasters',
            'api/virtual-tiles',
            'api/vrt-mosaic',
            'api/materialized-compression',
            'api/grid-raster-tessellation',
            'api/raster-sampling',
          ],
        },
        {
          type: 'category',
          label: 'VectorX',
          collapsed: true,
          link: { type: 'doc', id: 'api/vectorx-functions' },
          items: [
            'api/geometry-validity',
            'api/coverage-validity',
            'api/subdivide-geometries',
            'api/geometry-cleaning',
            'api/antimeridian',
            // 'api/shapely-distributed' — reserved for the Shapely Distributed page
          ],
        },
        { type: 'doc', id: 'api/gridx-functions', label: 'GridX' },
        {
          type: 'category',
          label: 'VizX',
          collapsed: false,
          link: { type: 'doc', id: 'api/vizx' },
          items: [
            'api/vizx-layers',
            'api/vizx-styles',
            'api/vizx-pmtiles',
            'api/vizx-vector',
            'api/vizx-raster',
          ],
        },
        { type: 'doc', id: 'api/pmtiles-functions', label: 'PMTiles' },
        { type: 'doc', id: 'api/tiles-functions', label: 'Tiles' },
        { type: 'doc', id: 'api/general-functions', label: 'General' },
        { type: 'doc', id: 'api/geoparquet-functions', label: 'GeoParquet' },
        { type: 'doc', id: 'api/stac', label: 'STAC' },
        { type: 'doc', id: 'api/genie', label: 'Genie' },
        { type: 'doc', id: 'api/raster-in-genie', label: 'Raster in Genie' },
        {
          type: 'category',
          label: 'Performance & Benchmarking',
          collapsed: true,
          items: [
            'api/performance',
            'api/benchmarking',
          ],
        },
      ],
    },
    {
      type: 'category',
      label: 'Geospatial Models',
      collapsed: true,
      link: { type: 'doc', id: 'models/overview' },
      items: [
        'models/overview',
        'models/geosam',
        'models/serving',
      ],
    },
    {
      type: 'category',
      label: 'Advanced Usage',
      collapsed: true,
      items: [
        'advanced/overview',
        'advanced/custom-udfs',
        'advanced/gdal-cli',
        'advanced/library-integration',
      ],
    },
    'developers',
    'security',
    'limitations',
    'support',
  ],
};

export default sidebars;

