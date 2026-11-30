import requests
import json
import logging
from collections import defaultdict, Counter
import xml.etree.ElementTree as ET
import urllib.parse
import re
import copy
import hashlib
import os
import time
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from datetime import datetime, timedelta

logger = logging.getLogger(__name__)

# ------------------------------
# Configurations
# ------------------------------

# Base URLs and site configurations
# PUBLIC_SITE_URL is the one written INTO the catalogs. The API root used for
# requests is chosen per task (see _start_catalog_run) and may be an internal one.
PUBLIC_SITE_URL = "https://ihp-wins.unesco.org/"
formatos_permitidos = ['KML', 'tif', 'tiff', 'geotiff', 'csv', 'wms', 'wmts', 'shape', 'shp']

# Timeout configuration (add timeouts to prevent tasks from hanging)
TIMEOUT_SECONDS = 120
INTERNAL_PROBE_TIMEOUT_SECONDS = 10

# A task raises before publishing when more than this share of its reads hit a
# transient failure (timeout, 5xx, 429), so a degraded catalog is never published.
MAX_TRANSIENT_READ_FAILURE_RATIO = 0.02

# Uploads stop STARTING this long after the task started; the files left out
# are picked up, stalest first, by the next run. Keep it below execution_timeout.
UPLOAD_SOFT_DEADLINE_SECONDS = 75 * 60

CATALOG_DATASET_SLUG = "terriajs-map-catalog-in-json-format"
CATALOG_DATASET_TITLE = "TerriaJS Map Catalog in JSON Format"
CATALOG_DATASET_NOTES = (
    "This dataset contains a collection of JSON files used to configure "
    "map catalogs in TerriaJS, an interactive geospatial data visualization "
    "platform. The files include detailed configurations for services such as "
    "WMS, WFS, and other geospatial resources, enabling the integration and "
    "visualization of diverse datasets in a user-friendly web interface. "
    "This resource is ideal for developers, researchers, and professionals "
    "who wish to customize or implement interactive map catalogs in their "
    "own applications using TerriaJS."
)
CATALOG_DATASET_TITLE_TRANSLATED = {
    "en": CATALOG_DATASET_TITLE,
    "es": "",
    "fr": "",
}
CATALOG_DATASET_NOTES_TRANSLATED = {
    "en": CATALOG_DATASET_NOTES,
    "es": "",
    "fr": "",
}

# Retry configuration
retry_strategy = Retry(
    total=2,
    backoff_factor=1,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET", "POST"]
)
adapter = HTTPAdapter(max_retries=retry_strategy)
http = requests.Session()
http.mount("https://", adapter)
http.mount("http://", adapter)

class _CatalogRun:
    """
    State of one task run: switches, caches and counters. With
    KubernetesExecutor each task runs in its own pod, so nothing here is
    shared between the two tasks of the DAG.
    """
    def __init__(self):
        self.started = time.monotonic()
        self.internal_root = ''  # internal CKAN root, only when it passed the probe
        self.dry_run = False
        self.force = False
        self.views = {}  # resource id -> Terria views (None when the call failed)
        self.sld_styles = {}  # (style url, 'raster' | 'vector') -> process_sld_styles() result
        self.gist_texts = {}  # gist url -> text
        self.reads = 0
        self.transient_failures = 0
        self.view_list_calls = 0
        self.sld_fetches = 0
        self.cache_hits = 0
        self.staged = []  # catalog files waiting for publish_staged_catalogs()

_run = _CatalogRun()

# ------------------------------
# Functions
# ------------------------------

def _is_truthy(value):
    if isinstance(value, str):
        return value.strip().lower() in ('1', 'true', 'yes', 'y', 'on')
    return bool(value)

def _api_base():
    """
    CKAN action API base for this task: the internal root when it passed the
    probe, the public site otherwise. Reads and uploads share it.
    """
    return (_run.internal_root or PUBLIC_SITE_URL.rstrip('/')) + '/api/3/action/'

def _request_headers():
    # A keep-alive connection to a ClusterIP stays pinned to a single pod.
    return {'Connection': 'close'} if _run.internal_root else None

def _is_transient_status(status_code):
    return status_code == 429 or status_code >= 500

def _resolve_internal_root(internal_url):
    """
    Returns the internal CKAN root to use, or '' to stay on the public one.
    The internal root is only used when status_show answers there and reports
    the public site_url, i.e. it is the same portal and the URLs it returns
    are the public ones.
    """
    internal_root = (internal_url or '').strip().rstrip('/')
    if not internal_root:
        return ''
    probe_url = f"{internal_root}/api/3/action/status_show"
    try:
        response = http.get(probe_url, timeout=INTERNAL_PROBE_TIMEOUT_SECONDS,
                            allow_redirects=False, headers={'Connection': 'close'})
        if response.status_code == 200:
            reported_site_url = str(response.json()['result'].get('site_url', ''))
            if reported_site_url.rstrip('/') == PUBLIC_SITE_URL.rstrip('/'):
                return internal_root
            logger.warning(f"Internal CKAN root {internal_root} reports site_url {reported_site_url!r}; using the public root")
        else:
            logger.warning(f"Internal CKAN root probe {probe_url} returned {response.status_code}; using the public root")
    except Exception as e:
        logger.warning(f"Internal CKAN root probe {probe_url} failed: {e}; using the public root")
    return ''

def _start_catalog_run(context):
    """
    Resets the per-task state and reads the run switches:
    - dag_run.conf["force_upload"]: upload even when the stored hash matches.
    - Variable TERRIA_CATALOG_DRY_RUN: generate everything, write nothing.
    - Variable TERRIA_CKAN_INTERNAL_URL: optional internal CKAN root.
    """
    global _run
    _run = _CatalogRun()
    conf = getattr(context.get('dag_run'), 'conf', None)
    if isinstance(conf, dict):
        _run.force = _is_truthy(conf.get('force_upload'))
    _run.dry_run = _is_truthy(Variable.get("TERRIA_CATALOG_DRY_RUN", default_var=""))
    _run.internal_root = _resolve_internal_root(Variable.get("TERRIA_CKAN_INTERNAL_URL", default_var=""))
    logger.info(
        f"catalog run config: api_root={_run.internal_root or PUBLIC_SITE_URL.rstrip('/')} "
        f"dry_run={_run.dry_run} force={_run.force}"
    )

def _finish_read_phase():
    """
    Logs the read counters and raises when too many reads failed, so that a
    catalog built from a degraded read phase is never published.
    """
    logger.info(
        f"read phase: view_list_calls={_run.view_list_calls} sld_fetches={_run.sld_fetches} "
        f"cache_hits={_run.cache_hits} transient_failures={_run.transient_failures} reads={_run.reads}"
    )
    if _run.transient_failures > MAX_TRANSIENT_READ_FAILURE_RATIO * _run.reads:
        raise RuntimeError(
            f"{_run.transient_failures} of {_run.reads} reads hit a transient failure "
            f"(more than {MAX_TRANSIENT_READ_FAILURE_RATIO:.0%}); nothing was published."
        )

def get_api_data(url, method="GET", json_body=None):
    """
    Performs an HTTP request to the given URL with retry logic and timeout.
    Supports both GET and POST methods for CKAN API compatibility.
    Redirects are not followed: requests would replay a redirected POST as GET.
    """
    _run.reads += 1
    try:
        if method.upper() == "POST":
            response = http.post(url, json=json_body or {}, timeout=TIMEOUT_SECONDS,
                                 allow_redirects=False, headers=_request_headers())
        else:
            response = http.get(url, timeout=TIMEOUT_SECONDS,
                                allow_redirects=False, headers=_request_headers())
        if response.status_code == 200:
            return response.json()
        else:
            if _is_transient_status(response.status_code):
                _run.transient_failures += 1
            logger.error(f"Error in request to {url}: {response.status_code} - {response.text[:200]}")
            return None
    except requests.exceptions.Timeout:
        _run.transient_failures += 1
        logger.error(f"Request to {url} timed out after {TIMEOUT_SECONDS} seconds")
        return None
    except Exception as e:
        _run.transient_failures += 1
        logger.error(f"Exception during request to {url}: {e}")
        return None

def _get_sld(style_url):
    """
    GET of an SLD file for process_sld_styles(). SLD files hosted on the portal
    are fetched through the internal root when it is in use; only the public
    prefix is rewritten, and only for this request.
    """
    fetch_url = style_url
    headers = None
    public_prefix = PUBLIC_SITE_URL.rstrip('/') + '/'
    if _run.internal_root and style_url.startswith(public_prefix):
        fetch_url = f"{_run.internal_root}/{style_url[len(public_prefix):]}"
        headers = _request_headers()
    _run.reads += 1
    _run.sld_fetches += 1
    try:
        response = http.get(fetch_url, timeout=TIMEOUT_SECONDS, headers=headers)
    except Exception:
        _run.transient_failures += 1
        raise
    if _is_transient_status(response.status_code):
        _run.transient_failures += 1
    return response

def process_sld_styles(style_url, resource_format):
    """
    Enhanced SLD processor with better error handling and TerriaJS compatibility.
    """
    # Input validation
    if not style_url or not isinstance(style_url, str):
        print(f"Invalid SLD URL provided: {style_url}")
        return None
    
    style_url = style_url.strip()
    if not style_url or style_url.lower() in ['na', 'none', 'null']:
        print("No valid SLD URL provided")
        return None
    
    try:
        response = _get_sld(style_url)
        if response.status_code == 200:
            sld_content = response.content
            if not sld_content or len(sld_content.strip()) == 0:
                print("SLD content is empty")
                return None
            
            # Try different decoding approaches for better compatibility
            content_str = None
            try:
                content_str = sld_content.decode('utf-8', errors='ignore')
            except UnicodeDecodeError:
                for encoding in ['latin-1', 'iso-8859-1', 'cp1252']:
                    try:
                        content_str = sld_content.decode(encoding, errors='ignore')
                        break
                    except UnicodeDecodeError:
                        continue
            
            if not content_str:
                print("Could not decode SLD content")
                return None
            
            # Clean problematic characters
            content_str = re.sub(r'[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]', '', content_str)
            
            try:
                root = ET.fromstring(content_str.encode('utf-8'))
            except ET.ParseError as e:
                print(f"XML parsing error: {e}")
                return None
            # Enhanced namespaces for better SLD compatibility
            namespaces = {
                'sld': 'http://www.opengis.net/sld',
                'se': 'http://www.opengis.net/se',
                'ogc': 'http://www.opengis.net/ogc',
                'xlink': 'http://www.w3.org/1999/xlink',
                'gml': 'http://www.opengis.net/gml',
                'ows': 'http://www.opengis.net/ows'
            }

            if resource_format in ['tif', 'tiff', 'geotiff', 'cog']:
                # Process raster styles for COG files
                colors = []
                legend_items = []
                try:
                    color_map_entries = root.findall('.//sld:ColorMapEntry', namespaces)
                    for entry in color_map_entries:
                        quantity = entry.get('quantity')
                        color = entry.get('color')
                        label = entry.get('label', '')
                        opacity = entry.get('opacity', '1.0')

                        if quantity and color:
                            try:
                                quantity_val = float(quantity)
                                opacity_val = float(opacity)

                                # Convert color to RGB string
                                if color.startswith('#'):
                                    hex_color = color.lstrip('#')
                                    rgb = tuple(int(hex_color[i:i + 2], 16) for i in (0, 2, 4))
                                    if opacity_val < 1.0:
                                        rgb_string = f"rgba({rgb[0]}, {rgb[1]}, {rgb[2]}, {opacity_val})"
                                    else:
                                        rgb_string = f"rgb({rgb[0]}, {rgb[1]}, {rgb[2]})"
                                else:
                                    rgb_string = color

                                colors.append([quantity_val, rgb_string])

                                # Create legend entry
                                legend_title = label if label else f"{quantity_val}"
                                legend_items.append({
                                    "title": legend_title,
                                    "color": rgb_string
                                })
                            except ValueError as e:
                                print(f"Error processing color map entry: {e}")
                                continue

                except Exception as e:
                    print(f"Error parsing SLD XML: {e}")
                    colors = []
                    legend_items = []

                return {
                    'colors': colors,
                    'legend_items': legend_items
                }

            elif resource_format in ['shp', 'shape']:
                # Process vector styles for SHP files using improved categorical approach
                styles = {
                    'legend_items': [],
                    'enum_colors': [],
                    'property_name': None  # To store the property used for styling
                }

                valid_property_name = None  # To store a valid property name

                # ElementTree Element.__bool__() returns False for elements
                # with 0 children even if they have text, so we must use
                # 'is not None' checks instead of 'or' chains.
                def _find_first(element, xpaths, ns):
                    for xpath in xpaths:
                        result = element.find(xpath, ns)
                        if result is not None:
                            return result
                    return None

                try:
                    # Enhanced SLD processing similar to the updated plugin
                    rules = root.findall('.//se:Rule', namespaces)
                    if not rules:
                        # Try alternative namespace patterns
                        rules = root.findall('.//sld:Rule', namespaces)
                    if not rules:
                        # Try without namespaces
                        rules = root.findall('.//Rule')
                    
                    print(f"Found {len(rules)} rules in SLD")
                    
                    for i, rule in enumerate(rules):
                        try:
                            # Skip problematic rules that might cause issues - enhanced check
                            rule_name = rule.get('name', '')
                            if 'Else' in rule_name or 'else' in rule_name.lower():
                                print(f"Rule {i+1}: Skipping else rule: {rule_name}")
                                continue
                            
                            # Check for ElseFilter first - these are fallback rules for unmatched values
                            else_filter = rule.find('.//se:ElseFilter', namespaces)
                            if else_filter is not None:
                                # ElseFilter rules don't have specific property values, skip them for styling
                                print(f"Rule {i+1}: Found ElseFilter - skipping for categorical styling")
                                continue

                            name = _find_first(rule, ['se:Name', 'sld:Name', 'Name'], namespaces)
                            title = _find_first(rule, ['.//se:Title', './/sld:Title', './/Title'], namespaces)
                            
                            # Enhanced color extraction - try multiple patterns
                            fill = _find_first(rule, [
                                './/se:Fill/se:SvgParameter[@name="fill"]',
                                './/sld:Fill/sld:CssParameter[@name="fill"]',
                                './/Fill/CssParameter[@name="fill"]',
                                './/se:PolygonSymbolizer/se:Fill/se:SvgParameter[@name="fill"]',
                            ], namespaces)
                            
                            # Enhanced property extraction
                            property_name_element = _find_first(rule, ['.//ogc:PropertyName', './/PropertyName'], namespaces)
                            property_value_element = _find_first(rule, ['.//ogc:Literal', './/Literal'], namespaces)

                            if fill is not None and fill.text and (name is not None or title is not None):
                                color = fill.text.strip()
                                
                                # Normalize color to hex format
                                if not color.startswith('#'):
                                    if color.startswith('0x'):
                                        color = '#' + color[2:]
                                    elif len(color) == 6 and all(c in '0123456789ABCDEFabcdef' for c in color):
                                        color = '#' + color
                                
                                # Generate label with better fallback
                                if title is not None and title.text and title.text.strip():
                                    label = title.text.strip()
                                elif name is not None and name.text and name.text.strip():
                                    label = name.text.strip()
                                else:
                                    label = f"Style {i+1}"

                                # Skip problematic "else" condition labels
                                if "is ''" in label or "else" in label.lower():
                                    print(f"Rule {i+1}: Skipping problematic label: '{label}'")
                                    continue

                                # Add to legend
                                styles['legend_items'].append({
                                    "title": label,
                                    "color": color.upper()  # Ensure uppercase hex
                                })

                                # Enhanced property processing for categorical data
                                if (property_name_element is not None and property_name_element.text and
                                    property_name_element.text.strip() and property_value_element is not None and
                                    property_value_element.text):

                                    property_value = property_value_element.text.strip()
                                    property_name = property_name_element.text.strip()
                                    
                                    if not valid_property_name:
                                        valid_property_name = property_name
                                    elif valid_property_name != property_name:
                                        print(f"Warning: Multiple property names found: {valid_property_name} vs {property_name}")

                                    # Skip problematic values - enhanced validation
                                    if (not property_value or 
                                        "is ''" in property_value or 
                                        "else" in property_value.lower() or
                                        property_value.strip() == '' or
                                        property_value.lower() in ['null', 'none', 'undefined']):
                                        print(f"Rule {i+1}: Skipping problematic property value: '{property_value}'")
                                        continue

                                    # For categorical data (geological codes, etc.), store as-is
                                    # TerriaJS enum mapping can handle non-numeric values
                                    styles['enum_colors'].append({
                                        "value": property_value,
                                        "color": color.upper()  # Use hex color for TerriaJS enum mapping
                                    })
                                    
                                    print(f"Rule {i+1}: Added categorical mapping '{property_value}' -> {color.upper()}")
                                    
                        except Exception as rule_error:
                            print(f"Error processing rule {i+1}: {rule_error}")
                            continue
                            
                except Exception as e:
                    print(f"Error parsing SLD XML: {e}")
                    styles['legend_items'] = []
                    styles['enum_colors'] = []
                    
                # Update property_name with valid_property_name
                styles['property_name'] = valid_property_name
                print(f"Processed SLD: {len(styles['legend_items'])} legend items, {len(styles['enum_colors'])} enum colors, property: {valid_property_name}")
                return styles
            else:
                return None
        else:
            print(f"Error fetching SLD styles from {style_url}: {response.status_code}")
            return None
    except requests.exceptions.Timeout:
        print(f"Request to {style_url} timed out after {TIMEOUT_SECONDS} seconds")
        return None
    except Exception as e:
        print(f"Error processing SLD: {e}")
        return None

def get_sld_styles(style_url, resource_format):
    """
    process_sld_styles() with a per-task cache keyed by (url, raster | vector).
    For any other format process_sld_styles() downloads the SLD and returns
    None, so the download is skipped.
    """
    if resource_format in ['tif', 'tiff', 'geotiff', 'cog']:
        style_kind = 'raster'
    elif resource_format in ['shp', 'shape']:
        style_kind = 'vector'
    else:
        return None
    if not isinstance(style_url, str):
        return process_sld_styles(style_url, resource_format)

    cache_key = (style_url, style_kind)
    if cache_key in _run.sld_styles:
        _run.cache_hits += 1
    else:
        _run.sld_styles[cache_key] = process_sld_styles(style_url, resource_format)
    # Each item gets its own copy of the lists it embeds
    return copy.deepcopy(_run.sld_styles[cache_key])

def fetch_gist_text(gist_url):
    """
    Returns the text of a gist with a custom config ('{}' when it cannot be
    fetched), cached per task. Callers parse it on every use because the
    parsed config is modified in place.
    """
    if gist_url in _run.gist_texts:
        _run.cache_hits += 1
        return _run.gist_texts[gist_url]

    _run.reads += 1
    try:
        response = http.get(gist_url, timeout=TIMEOUT_SECONDS)
        if response.status_code == 200:
            decoded_param = response.text
        else:
            if _is_transient_status(response.status_code):
                _run.transient_failures += 1
            decoded_param = '{}'
    except Exception as e:
        _run.transient_failures += 1
        print(f"Error fetching gist config: {e}")
        decoded_param = '{}'

    _run.gist_texts[gist_url] = decoded_param
    return decoded_param

def fetch_terria_views(resource_id):
    """
    Returns the Terria views of a resource, or None when they could not be
    obtained. One resource_view_list call per resource and task: the result,
    a failure included, is cached.
    """
    if resource_id in _run.views:
        _run.cache_hits += 1
        return _run.views[resource_id]

    view_url = f"{_api_base()}resource_view_list"
    view_params = {"id": resource_id}
    terria_views = None
    _run.reads += 1
    _run.view_list_calls += 1
    try:
        response = http.post(view_url, json=view_params, timeout=TIMEOUT_SECONDS,
                             allow_redirects=False, headers=_request_headers())
        if response.status_code == 200:
            view_data = response.json()
            terria_views = [view for view in view_data.get('result', [])
                           if view.get('view_type') == 'terria_view']
        else:
            if _is_transient_status(response.status_code):
                _run.transient_failures += 1
            print(f"Error obtaining views for resource {resource_id}: {response.status_code}")
            print(response.text)
    except Exception as e:
        _run.transient_failures += 1
        print(f"Exception during request to {view_url}: {e}")

    _run.views[resource_id] = terria_views
    return terria_views

def format_dataset_item(resource, package_id, notes, org_info, view_index=0):
    """
    Formats a dataset item, including styles and legends if available.

    Args:
        resource: Resource data dictionary
        package_id: ID of the package
        notes: Additional notes
        org_info: Dictionary containing organization information
        view_index: Index of the Terria view to use (default 0)

    Returns:
        tuple: (formatted_element, total_views)
    """
    resource_id = resource['id']
    resource_format = resource['format'].lower()
    # Fix para recursos sin nombre - generar nombre por defecto (del plugin)
    resource_name = resource.get('name', '').strip()
    if not resource_name or resource_name.lower() in ['', 'none', 'null', 'undefined', 'unnamed resource']:
        # Usar el ID del recurso o un nombre genérico
        resource_name = resource.get('id', f"Resource_{hash(resource.get('url', 'sin_url')) % 10000}")
    resource_url = resource['url']
    resource_description = resource.get('description', '')

    # Adjust the type if necessary
    if resource_format in ["tif", "tiff", "geotiff"]:
        resource_format = "cog"

    # Create the base element
    elemento = {
        "name": resource_name,
        "type": resource_format,
        "id": resource_id,
        "url": resource_url,
        'description': (notes or '') + '<br/><br/><strong>Dataset URL: </strong> <a href="' + PUBLIC_SITE_URL + 'dataset/' + package_id + '">' + PUBLIC_SITE_URL + 'dataset/' + package_id + '</a>',
        "info": [
            {
                "name": f"Organization: {org_info['display_name']}",
                "content": f"<img style=\"max-width:300px;width:100%\" alt=\"{org_info['display_name']}\" src=\"{org_info['image_display_url']}\" /><br/>{org_info['description']}<br/>"
            },
            {"name": "File Description", "content": resource_description},
            {"name": "Availability", "content": resource.get("availability", "")},
            {"name": "Last Modified", "content": resource.get("last_modified", "")},
            {"name": "Created", "content": resource.get("created", "")}
        ],
        "infoSectionOrder": [
            f"Organization: {org_info['display_name']}",
            "About Dataset",
            "File Description",
            "Availability",
            "Last Modified",
            "Created"
        ]
    }

    # Obtain Terria view and styles (one cached call per resource)
    terria_views = fetch_terria_views(resource_id)

    custom_config = None
    style_config = None
    total_views = 0
    view_name = ""

    # When the views could not be obtained the item goes out without style
    if terria_views is not None:
        total_views = len(terria_views)

        if total_views > 0:
            if view_index >= total_views:
                view_index = 0  # Reset to first view if index is out of range

            selected_view = terria_views[view_index]

            custom_config = selected_view.get('custom_config')
            style_url = selected_view.get('style')
            view_name = selected_view.get('title', '')

            # Modify resource name if there are multiple views
            if total_views > 1:
                resource_name = f"{resource_name} - {view_name}"
                print(f"Resource name: {resource_name}")
                elemento['name'] = resource_name
                elemento['id'] = f"{resource_id}-{view_index}"

            # Process styles if available
            if style_url and style_url != 'NA':
                style_config = get_sld_styles(style_url, resource_format)

    # Apply styles from SLD if available
    if style_config:
        if resource_format in ['cog', 'tif', 'tiff', 'geotiff']:
            # For raster data (COG files) - Apply enhanced processing similar to the updated plugin
            colors = style_config['colors']
            legend_items = style_config['legend_items']

            # Filter out transparent/nodata values for binary masks
            # If a color entry has opacity 0, it should be treated as nodata, not as a color to render
            filtered_colors = []
            nodata_values = []

            for quantity_val, rgb_string in colors:
                if rgb_string.startswith("rgba(") and ", 0.0)" in rgb_string:
                    # This is a fully transparent color, treat as nodata
                    nodata_values.append(quantity_val)
                else:
                    filtered_colors.append([quantity_val, rgb_string])

            # Build renderOptions with enhanced transparency handling
            render_options = {
                "single": {
                    "colors": filtered_colors if filtered_colors else colors,
                    "useRealValue": True,
                    "type": "discrete"
                }
            }

            # Add nodata specification if we found transparent values
            if nodata_values:
                render_options["nodata"] = nodata_values[0] if len(nodata_values) == 1 else nodata_values

            # Set domain to help TerriaJS calculate min/max for binary masks
            all_quantities = [quantity_val for quantity_val, _ in colors]
            if nodata_values:
                all_quantities.extend(nodata_values)

            if all_quantities:
                min_val = min(all_quantities)
                max_val = max(all_quantities)
                # Set domain for the single band
                render_options["single"]["domain"] = [min_val, max_val]

            elemento['renderOptions'] = render_options
            elemento['opacity'] = 0.8

            # Corrected legends structure
            elemento['legends'] = [
                {
                    "title": "Legend",
                    "items": legend_items
                }
            ]
        elif resource_format in ['shp', 'shape']:
            # For vector data (SHP files) using improved categorical styling
            if style_config['enum_colors'] and style_config['property_name']:
                property_name = style_config['property_name']
                
                # Determine if data is numeric or categorical like in the updated plugin
                numeric_count = 0
                categorical_count = 0
                
                for enum_item in style_config['enum_colors']:
                    try:
                        float(enum_item['value'])
                        numeric_count += 1
                    except (ValueError, TypeError):
                        categorical_count += 1
                
                # Use enum mapping for categorical data (which is typical for geological codes)
                use_categorical = categorical_count > numeric_count
                
                if use_categorical:
                    # Configure for categorical data using enum mapping
                    elemento['styles'] = [{
                        "id": "sld-style",
                        "title": f"SLD Style ({property_name})",
                        "color": {
                            "mapType": "enum",
                            "colorColumn": property_name,
                            "enumColors": style_config['enum_colors'],
                            "nullColor": "#808080"
                        }
                    }]
                    elemento['activeStyle'] = "sld-style"
                    print(f"Applied categorical enum styling with {len(style_config['enum_colors'])} mappings on column '{property_name}'")
                else:
                    # Configure for numeric data using bin mapping
                    bin_maximums = []
                    bin_colors = []
                    
                    # Sort enum_colors by numeric value for proper bin mapping
                    sorted_enum_colors = sorted(style_config['enum_colors'], 
                                              key=lambda x: float(x['value']) if x['value'].replace('.','',1).replace('-','',1).isdigit() else float('inf'))
                    
                    for enum_item in sorted_enum_colors:
                        try:
                            bin_maximums.append(float(enum_item['value']))
                            bin_colors.append(enum_item['color'])
                        except (ValueError, TypeError):
                            continue
                    
                    if bin_maximums:
                        elemento['styles'] = [{
                            "id": "sld-style", 
                            "title": f"SLD Style ({property_name})",
                            "color": {
                                "mapType": "bin",
                                "colorColumn": property_name,
                                "binMaximums": bin_maximums,
                                "binColors": bin_colors,
                                "nullColor": "#808080"
                            }
                        }]
                        elemento['activeStyle'] = "sld-style"
                        print(f"Applied numeric bin styling with {len(bin_maximums)} bins on column '{property_name}'")
                
                # Common properties for both categorical and numeric
                elemento['opacity'] = 0.8
                
                # GeoJsonTraits for shapefile rendering improvements
                # These properties help with 3D positioning and rendering performance
                elemento['clampToGround'] = True  # Default per TerriaJS docs, helps with geological layers
                
                # Disable forceCesiumPrimitives for complex datasets to prevent conflicts in categorical styling
                # This fix ensures proper categorical styling without rendering conflicts
                elemento['forceCesiumPrimitives'] = False
                print(f"Disabled forceCesiumPrimitives for categorical styling to prevent conflicts ({len(style_config['enum_colors'])} categories)")
                
                # Add legends
                elemento['legends'] = [
                    {
                        "title": "Legend", 
                        "items": style_config['legend_items']
                    }
                ]
            else:
                # If we have legend items but no proper styling, try to create basic categorical styling
                if style_config['legend_items'] and style_config['enum_colors']:
                    print(f"Attempting to create basic categorical styling with {len(style_config['legend_items'])} legend items")
                    # Try to create a basic style with available data
                    basic_enum_colors = []
                    for item in style_config['legend_items']:
                        basic_enum_colors.append({
                            "value": item["title"],
                            "color": item["color"]
                        })
                    
                    if basic_enum_colors:
                        # Create a basic categorical style
                        elemento['styles'] = [{
                            "id": "basic-categorical-style",
                            "title": "Basic Categorical Style",
                            "color": {
                                "mapType": "enum",
                                "colorColumn": style_config['property_name'] or "UNKNOWN_COLUMN",
                                "enumColors": basic_enum_colors,
                                "nullColor": "#808080"
                            }
                        }]
                        elemento['activeStyle'] = "basic-categorical-style"
                        elemento['opacity'] = 0.8
                        elemento['clampToGround'] = True
                        elemento['forceCesiumPrimitives'] = False  # Disabled to prevent conflicts in categorical styling
                        print(f"Created basic categorical style with {len(basic_enum_colors)} enum colors")
                        
                        # Add legends
                        elemento['legends'] = [
                            {
                                "title": "Legend", 
                                "items": style_config['legend_items']
                            }
                        ]
                    else:
                        # Fallback to legend-only styling
                        elemento['legends'] = [
                            {
                                "title": "Legend",
                                "items": style_config['legend_items']
                            }
                        ]
                        elemento['opacity'] = 0.8
                        elemento['clampToGround'] = True
                        elemento['forceCesiumPrimitives'] = False  # Disabled to prevent conflicts in categorical styling
                        print(f"Applied legend-only styling with {len(style_config['legend_items'])} items")
                elif style_config['legend_items']:
                    # Only legends available
                    elemento['legends'] = [
                        {
                            "title": "Legend",
                            "items": style_config['legend_items']
                        }
                    ]
                    elemento['opacity'] = 0.8
                    elemento['clampToGround'] = True
                    elemento['forceCesiumPrimitives'] = False  # Disabled to prevent conflicts in categorical styling
                    print(f"Applied legend-only styling with {len(style_config['legend_items'])} items")
    
    # Process custom_config if available (can be combined with SLD styles)
    if custom_config and custom_config not in ['NA', '']:
        try:
            # Extract the 'start' or 'share' parameter from the URL
            parsed_url = urllib.parse.urlparse(custom_config)
            fragment = parsed_url.fragment
            
            if fragment.startswith('share='):
                # Case of URL with #share (gist)
                gist_id = fragment.split('=g-')[1]
                gist_url = f'https://gist.githubusercontent.com/pabrojast/{gist_id}/raw/Terriajs-usercatalog.json'
                decoded_param = fetch_gist_text(gist_url)
            else:
                # Original case with #start
                start_param = fragment.split('=', 1)[1]
                decoded_param = urllib.parse.unquote(start_param)
            
            # Parse the JSON
            custom_data = json.loads(decoded_param)
            
            # Helper function to decode names (like in the plugin)
            def decode_names(obj):
                if isinstance(obj, dict):
                    new_dict = {}
                    for key, value in obj.items():
                        # Decode the key if it contains '+'
                        new_key = urllib.parse.unquote_plus(key) if '+' in key else key
                        
                        if isinstance(value, dict):
                            # If there are specific fields that contain names
                            if 'name' in value:
                                value['name'] = urllib.parse.unquote_plus(value['name'])
                            if 'title' in value:
                                value['title'] = urllib.parse.unquote_plus(value['title'])
                            if 'legend' in value and isinstance(value['legend'], dict):
                                if 'title' in value['legend']:
                                    value['legend']['title'] = urllib.parse.unquote_plus(value['legend']['title'])
                            
                            value = decode_names(value)
                        elif isinstance(value, list):
                            value = [urllib.parse.unquote_plus(item) if isinstance(item, str) else decode_names(item) for item in value]
                        elif isinstance(value, str) and '+' in value:
                            value = urllib.parse.unquote_plus(value)
                            
                        new_dict[new_key] = value
                    return new_dict
                elif isinstance(obj, list):
                    return [decode_names(item) for item in obj]
                return obj

            # Decode all names in the custom config
            custom_data = decode_names(custom_data)
            
            # Apply styles from custom config
            for init_source in custom_data.get('initSources', []):
                if 'models' in init_source:
                    for model_key, model_value in init_source['models'].items():
                        # Apply existing legends and styles from custom config
                        # These override any SLD styles that were already applied
                        if 'legends' in model_value:
                            elemento['legends'] = model_value['legends']
                        if 'styles' in model_value:
                            elemento['styles'] = model_value['styles']
                            if 'activeStyle' in model_value:
                                elemento['activeStyle'] = model_value['activeStyle']
                        if 'renderOptions' in model_value:
                            elemento['renderOptions'] = model_value['renderOptions']
                        if 'opacity' in model_value:
                            elemento['opacity'] = model_value['opacity']

        except Exception as e:
            print(f"Error processing custom config for {resource_id}: {e}")

    return elemento, total_views

def convert_sets_to_lists(obj):
    """
    Converts any sets in the object to lists for JSON serialization.
    """
    if isinstance(obj, set):
        return list(obj)
    elif isinstance(obj, dict):
        return {k: convert_sets_to_lists(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [convert_sets_to_lists(v) for v in obj]
    return obj

def write_catalog_file(catalog_data, filename, entity_name=None, entity_type=None):
    """
    Writes a catalog to a JSON file with additional configuration.
    """
    # Determine what to include in the output based on filename
    if filename == 'IHP-WINS.json':
        # For 'IHP-WINS.json', only include 'catalog' and add name
        final_data = {
            "catalog": catalog_data['catalog'],
            "name": "IHP-WINS"
        }
    else:
        # Collect workbench items and models when necessary
        workbench_items = []
        container_ids = {}

        # Collect all items for the workbench
        def collect_items(members, parent_path="/"):
            for item in members:
                if item['type'] == 'group':
                    current_path = f"{parent_path}//{item['name']}"
                    container_ids[current_path] = {
                        "isOpen": True,
                        "knownContainerUniqueIds": [parent_path],
                        "type": "group"
                    }
                    collect_items(item['members'], current_path)
                else:
                    workbench_items.append(item['id'])
                    container_ids[item['id']] = {
                        "show": True,
                        "isOpenInWorkbench": True,
                        "knownContainerUniqueIds": [parent_path],
                        "type": item['type']
                    }

        # Process catalog members
        collect_items(catalog_data['catalog'][0]['members'])

        # Now determine what to include
        if filename.startswith('tag_'):
            # For tag files, include catalog, workbench, models, but without 'version' and 'initSources'
            final_data = {
                "catalog": catalog_data['catalog'],
                "workbench": workbench_items,
                "models": {
                    **container_ids,
                    "/": {"type": "group"}
                },
                "viewerMode": "3dSmooth",
                "focusWorkbenchItems": True,
                "baseMaps": {
                    "defaultBaseMapId": "basemap-positron",
                    "previewBaseMapId": "basemap-positron"
                }
            }
        elif entity_type == 'organization':
            # For organization files, include 'previewedItemId'
            final_data = {
                "catalog": catalog_data['catalog'],
                "previewedItemId": f"//{entity_name}"
            }
        else:
            # For other files, include only 'catalog'
            final_data = {
                "catalog": catalog_data['catalog']
            }

    with open(filename, 'w', encoding='utf-8') as f:
        json.dump(final_data, f, ensure_ascii=False, indent=2)

def stage_catalog_file(file_path, entity_name=None, entity_type='organization'):
    """
    Queues a generated catalog file for publish_staged_catalogs().

    Args:
        file_path (str): Path to the file to upload
        entity_name (str): Name of the organization or tag (optional)
        entity_type (str): Type of the entity ('organization' or 'tag')
    """
    # Determine the final name and description based on entity type
    if entity_name:
        if entity_type == 'organization':
            final_name = f"{entity_name}.json"
            # Description in English for organizations
            description = (
                f"TerriaJS configuration file for {entity_name}'s map catalog. "
                f"This JSON file contains the visualization settings and data layers "
                f"specific to {entity_name}'s geospatial resources."
            )
        elif entity_type == 'tag':
            final_name = f"tag_{entity_name}.json"  # Added 'tag_' prefix
            # Description in English for tags
            description = (
                f"TerriaJS configuration file for datasets tagged with '{entity_name}'. "
                f"This JSON file contains the visualization settings and data layers "
                f"for all datasets associated with the '{entity_name}' tag."
            )
        else:
            final_name = f"{entity_name}.json"
            description = "TerriaJS configuration file."
    else:
        final_name = "IHP-WINS.json"
        # Description in English for the main file
        description = (
            "Main TerriaJS configuration file for the IHP-WINS map catalog. "
            "This JSON file contains the consolidated visualization settings "
            "and data layers from all contributing organizations and tags."
        )

    # The bytes are kept in memory: tags that differ only in case share the
    # local file name, so the file may be overwritten before it is uploaded.
    with open(file_path, 'rb') as f:
        content = f.read()

    _run.staged.append({
        'name': final_name,
        'description': description,
        # The upload filename ends up in the public resource URL: it must stay
        # the one requests used to take from the open file.
        'upload_filename': os.path.basename(file_path),
        'content': content,
        'sha256': hashlib.sha256(content).hexdigest()
    })

def publish_staged_catalogs():
    """
    Publishes the staged catalog files to the catalog dataset.

    A single authenticated package_show gives the existing resources by name.
    A file is skipped when the stored hash equals its sha256, created when the
    resource is missing and updated on the same resource id otherwise. New
    resources go first, then the stalest ones. No upload starts after the soft
    deadline (the next run picks up the rest) and a failed upload fails the
    task once all the others had their turn.
    """
    ckan_api_url = _api_base()
    # The token only goes on calls to the catalog dataset; every other read is anonymous
    headers = {"Authorization": Variable.get("APIDEV")}
    if _run.internal_root:
        headers["Connection"] = "close"

    def _safe_json(response):
        try:
            return response.json()
        except ValueError:
            return {"success": False, "raw": response.text[:500]}

    def _extras_to_dict(package):
        extras = {}
        for item in package.get("extras", []):
            key = item.get("key")
            if key:
                extras[key] = item.get("value")
        return extras

    def _parse_translated_field(value):
        if isinstance(value, dict):
            return value
        if isinstance(value, str) and value:
            try:
                parsed = json.loads(value)
                if isinstance(parsed, dict):
                    return parsed
            except (TypeError, ValueError):
                return {}
        return {}

    def _build_package_metadata_patch_payload(package):
        extras = _extras_to_dict(package)
        payload = {
            "id": package["id"],
            "title": CATALOG_DATASET_TITLE,
            "notes": CATALOG_DATASET_NOTES,
            "title_translated": json.dumps(CATALOG_DATASET_TITLE_TRANSLATED),
            "notes_translated": json.dumps(CATALOG_DATASET_NOTES_TRANSLATED),
            # CKAN scheming fields may live at top level or inside extras.
            "contact_email": package.get("contact_email", extras.get("contact_email", "")),
            "dcat_type": package.get("dcat_type", extras.get("dcat_type", "")),
            "identifier": package.get("identifier", extras.get("identifier", "")),
            "language": package.get("language", extras.get("language", "")),
            "topic": package.get("topic", extras.get("topic", "")),
        }
        return {key: value for key, value in payload.items() if value is not None}

    def _metadata_is_synced(package):
        extras = _extras_to_dict(package)
        current_title_translated = _parse_translated_field(
            package.get("title_translated", extras.get("title_translated", {}))
        )
        current_notes_translated = _parse_translated_field(
            package.get("notes_translated", extras.get("notes_translated", {}))
        )
        return (
            package.get("title", "") == CATALOG_DATASET_TITLE
            and package.get("notes", "") == CATALOG_DATASET_NOTES
            and (
                not current_title_translated
                or current_title_translated == CATALOG_DATASET_TITLE_TRANSLATED
            )
            and (
                not current_notes_translated
                or current_notes_translated == CATALOG_DATASET_NOTES_TRANSLATED
            )
        )

    def _refresh_package(package_id):
        package_show_url = f"{ckan_api_url}package_show"
        response = requests.post(
            package_show_url,
            json={"id": package_id},
            headers=headers,
            timeout=TIMEOUT_SECONDS,
            allow_redirects=False
        )
        if response.status_code != 200:
            raise RuntimeError(
                f"Failed to refresh package {package_id}: "
                f"{response.status_code} - {response.text[:200]}"
            )
        body = _safe_json(response)
        if not body.get("success"):
            raise RuntimeError(f"Failed to refresh package {package_id}: {body}")
        return body["result"]

    def _sync_catalog_package_metadata(package):
        if _metadata_is_synced(package):
            return package

        payload = _build_package_metadata_patch_payload(package)
        patch_url = f"{ckan_api_url}package_patch"
        response = requests.post(
            patch_url,
            json=payload,
            headers=headers,
            timeout=TIMEOUT_SECONDS,
            allow_redirects=False
        )
        body = _safe_json(response)

        if response.status_code == 200 and body.get("success"):
            refreshed_package = _refresh_package(package["id"])
            if _metadata_is_synced(refreshed_package):
                logger.info("Dataset metadata updated via package_patch")
                return refreshed_package

            logger.warning(
                "package_patch succeeded for %s but metadata verification failed",
                package.get("name", package.get("id", "unknown-package"))
            )
            return refreshed_package

        # Do not fall back to package_update here. Updating a dataset without
        # explicitly preserving its resources can cause CKAN to recreate or
        # drop them, which changes resource IDs and leaves only the last upload.
        logger.error(
            "Failed to synchronize dataset metadata for %s via package_patch. "
            "status=%s body=%s",
            package.get("name", package.get("id", "unknown-package")),
            response.status_code,
            body
        )
        return package

    # Get the catalog dataset once per task (use POST for CKAN 2.10+ compatibility)
    package_show_url = f"{ckan_api_url}package_show"
    response = requests.post(
        package_show_url,
        json={"id": CATALOG_DATASET_SLUG},
        headers=headers,
        timeout=TIMEOUT_SECONDS,
        allow_redirects=False
    )
    if response.status_code != 200:
        raise RuntimeError(f"Failed to retrieve package for upload: {response.status_code} - {response.text[:200]}")
    package_data = _safe_json(response)
    if not package_data.get("success"):
        raise RuntimeError(f"Failed to parse package_show response: {package_data}")

    package = package_data["result"]
    if not _run.dry_run:
        package = _sync_catalog_package_metadata(package)
    elif not _metadata_is_synced(package):
        logger.info("dry run: dataset metadata is out of sync, package_patch skipped")
    package_id = package['id']

    # Existing resources by name (the first one wins, as the lookup always did)
    existing_by_name = {}
    for resource in package.get('resources', []):
        existing_by_name.setdefault(resource.get('name'), resource)

    # A name staged twice keeps its last file, the one that used to be uploaded last
    staged = list({item['name']: item for item in _run.staged}.values())

    pending = []
    unchanged = 0
    for item in staged:
        existing_resource = existing_by_name.get(item['name'])
        if existing_resource is None:
            decision = 'create'
        elif existing_resource.get('hash') == item['sha256'] and not _run.force:
            decision = 'unchanged'
        else:
            decision = 'update'
        if _run.dry_run:
            logger.info(f"dry run: {item['name']} decision={decision} sha256={item['sha256']}")
        if decision == 'unchanged':
            unchanged += 1
        else:
            pending.append((item, existing_resource))

    # New resources first, then the existing ones by last_modified (stalest first)
    pending.sort(key=lambda entry: (entry[1] is not None, (entry[1] or {}).get('last_modified') or ''))

    if _run.dry_run:
        logger.info(f"dry run: {len(pending)} upload(s) not sent, nothing was written")
        pending = []

    uploaded = created = deferred = failed = hash_not_stored = 0
    for position, (item, existing_resource) in enumerate(pending):
        if time.monotonic() - _run.started >= UPLOAD_SOFT_DEADLINE_SECONDS:
            deferred = len(pending) - position
            logger.warning(f"Soft upload deadline reached: {deferred} file(s) deferred to the next run")
            break

        final_name = item['name']
        files = {'upload': (item['upload_filename'], item['content'])}
        data_dict = {
            'package_id': package_id,
            'format': 'JSON',
            'name': final_name,
            'description': item['description'],
            # resource_update drops every field that is not sent, the hash included
            'hash': item['sha256']
        }

        try:
            if existing_resource is not None:
                # Update the existing resource
                data_dict['id'] = existing_resource['id']
                update_url = f"{ckan_api_url}resource_update"
                response = requests.post(update_url, headers=headers, data=data_dict, files=files, timeout=TIMEOUT_SECONDS, allow_redirects=False)
            else:
                # Create a new resource
                create_url = f"{ckan_api_url}resource_create"
                response = requests.post(create_url, headers=headers, data=data_dict, files=files, timeout=TIMEOUT_SECONDS, allow_redirects=False)

            logger.info(f"Upload {final_name}: Status={response.status_code}")
            resp_data = _safe_json(response)
            if response.status_code == 200 and resp_data.get('success'):
                uploaded += 1
                if existing_resource is None:
                    created += 1
                if (resp_data.get('result') or {}).get('hash') != item['sha256']:
                    hash_not_stored += 1
            else:
                failed += 1
                logger.error(f"Upload failed for {final_name}: {resp_data.get('error', resp_data)}")
        except requests.exceptions.Timeout:
            failed += 1
            logger.error(f"Upload to CKAN timed out after {TIMEOUT_SECONDS} seconds for {final_name}")
        except Exception as e:
            failed += 1
            logger.error(f"Error in upload to CKAN for {final_name}: {e}")

    if hash_not_stored:
        logger.warning(
            f"{hash_not_stored} upload(s) did not come back with the hash that was sent: "
            "those files will be uploaded again on the next run"
        )
    logger.info(
        f"publish summary: generated={len(staged)} unchanged={unchanged} uploaded={uploaded} "
        f"created={created} deferred={deferred} failed={failed}"
    )
    if failed:
        raise RuntimeError(f"{failed} catalog upload(s) failed")

def generate_and_upload_catalog(**context):
    _start_catalog_run(context)
    base_url = _api_base()

    # 1. Obtain package IDs from the organization
    package_list_url = f"{base_url}package_list"
    package_list_data = get_api_data(package_list_url)

    if package_list_data and 'result' in package_list_data:
        package_ids = package_list_data['result']
    else:
        raise RuntimeError("Failed to obtain package IDs from CKAN API.")

    logger.info(f"Found {len(package_ids)} packages to process")

    # Create data structures for grouping
    datasets_by_org = defaultdict(lambda: defaultdict(list))
    org_info_cache = {}
    processed_count = 0
    skipped_count = 0

    # Main loop to process resources
    for package_id in package_ids:
        package_show_url = f"{base_url}package_show"
        package_data = get_api_data(package_show_url, method="POST", json_body={"id": package_id})

        if not package_data or 'result' not in package_data:
            skipped_count += 1
            continue

        org = package_data['result'].get('organization')
        if not org:
            skipped_count += 1
            continue
        org_name = org.get('title', 'No Organization')
        org_id = org.get('name')
        dataset_title = package_data['result']['title']
        notes = package_data['result'].get('notes', '')
        resources = package_data['result'].get('resources', [])

        # Retrieve organization details if not already cached
        if org_name not in org_info_cache:
            org_url = f"{base_url}organization_show?id={org_id}"
            org_data = get_api_data(org_url)
            if org_data and 'result' in org_data:
                org_result = org_data['result']
                org_info = {
                    'display_name': org_result.get('display_name', org_name),
                    'description': org_result.get('description', ''),
                    'image_display_url': org_result.get('image_display_url', '')
                }
                org_info_cache[org_name] = org_info
            else:
                org_info_cache[org_name] = {'display_name': org_name, 'description': '', 'image_display_url': ''}

        org_info = org_info_cache[org_name]

        # Filter and process resources
        for resource in resources:
            resource_format = resource.get('format', '').lower()
            if resource_format in [f.lower() for f in formatos_permitidos]:
                formatted_item, total_views = format_dataset_item(resource, package_id, notes, org_info)
                datasets_by_org[org_name][dataset_title].append(formatted_item)

                if total_views > 1:
                    view_index = 1
                    while view_index < total_views:
                        formatted_item, _ = format_dataset_item(resource, package_id, notes, org_info, view_index)
                        datasets_by_org[org_name][dataset_title].append(formatted_item)
                        view_index += 1

        processed_count += 1

    logger.info(f"Processed {processed_count} packages, skipped {skipped_count}")
    if processed_count == 0:
        raise RuntimeError(f"No packages were processed successfully out of {len(package_ids)}. Check CKAN API connectivity.")
    _finish_read_phase()

    # Create the final catalog structure
    catalog = {
        "catalog": []
    }

    # Build the hierarchy and create individual organization files
    for org_name, datasets in datasets_by_org.items():
        org_info = org_info_cache[org_name]
        # Create structure for the individual organization file
        org_catalog = {
            "catalog": [{
                "name": org_name,
                "type": "group",
                "members": [],
                "info": [
                    {
                        "name": f"Organization: {org_info['display_name']}",
                        "content": f"<img style=\"max-width:300px;width:100%\" alt=\"{org_info['display_name']}\" src=\"{org_info['image_display_url']}\" /><br/>{org_info['description']}<br/>"
                    }
                ],
                "infoSectionOrder": [
                    f"Organization: {org_info['display_name']}"
                ]
            }]
        }

        # Create structure for the main catalog
        org_group = {
            "name": org_name,
            "type": "group",
            "members": [],
            "info": [
                {
                    "name": f"Organization: {org_info['display_name']}",
                    "content": f"<img style=\"max-width:300px;width:100%\" alt=\"{org_info['display_name']}\" src=\"{org_info['image_display_url']}\" /><br/>{org_info['description']}<br/>"
                }
            ],
            "infoSectionOrder": [
                f"Organization: {org_info['display_name']}"
            ]
        }

        for dataset_title, items in datasets.items():
            dataset_group = {
                "name": dataset_title,
                "type": "group",
                "members": items,
                "info": [
                    {
                        "name": f"About Dataset",
                        "content": notes or ''
                    }
                ],
                "infoSectionOrder": [
                    "About Dataset"
                ]
            }
            org_group["members"].append(dataset_group)
            org_catalog["catalog"][0]["members"].append(dataset_group)

        catalog["catalog"].append(org_group)

        # Save and stage individual organization file
        org_filename = f"catalog_{org_name.lower().replace(' ', '_')}.json"
        write_catalog_file(convert_sets_to_lists(org_catalog), org_filename, entity_name=org_name, entity_type='organization')
        logger.info(f"Catalog for {org_name} saved to: {org_filename}")
        stage_catalog_file(org_filename, entity_name=org_name, entity_type='organization')

    # Save and stage consolidated file, then publish everything
    write_catalog_file(convert_sets_to_lists({"catalog": catalog["catalog"]}), "IHP-WINS.json")
    logger.info(f"Consolidated catalog saved to: IHP-WINS.json with {len(catalog['catalog'])} organizations")
    stage_catalog_file("IHP-WINS.json")
    publish_staged_catalogs()

def generate_and_upload_catalog_by_tag(**context):
    _start_catalog_run(context)
    base_url = _api_base()

    # 1. Obtain the list of tags
    tag_list_url = f"{base_url}tag_list"
    tag_list_data = get_api_data(tag_list_url)
    if tag_list_data and 'result' in tag_list_data:
        tag_names = tag_list_data['result']
    else:
        raise RuntimeError("Failed to obtain tag list from CKAN API.")

    logger.info(f"Found {len(tag_names)} tags to process")

    # Create data structures for grouping
    datasets_by_tag = defaultdict(lambda: defaultdict(list))

    # Main loop to process tags
    for tag_name in tag_names:
        # Omit the tag 'IHP-WINS' to prevent conflict with IHP-WINS.json
        if tag_name == 'IHP-WINS':
            continue

        tag_show_url = f"{base_url}tag_show?id={urllib.parse.quote_plus(tag_name)}&include_datasets=True"
        tag_data = get_api_data(tag_show_url)
        if not tag_data or 'result' not in tag_data:
            continue

        datasets = tag_data['result'].get('packages', [])
        for dataset in datasets:
            package_id = dataset['id']
            dataset_title = dataset['title']
            notes = dataset.get('notes', '')
            resources = dataset.get('resources', [])
            # The key is present but null for a dataset without organization
            org = dataset.get('organization') or {}
            org_info = {
                'display_name': org.get('title', ''),
                'description': org.get('description', ''),
                'image_display_url': org.get('image_display_url', '')
            }

            # Process resources
            for resource in resources:
                resource_format = resource.get('format', '').lower()
                if resource_format in [f.lower() for f in formatos_permitidos]:
                    formatted_item, total_views = format_dataset_item(resource, package_id, notes, org_info)
                    datasets_by_tag[tag_name][dataset_title].append(formatted_item)

                    # Handle multiple views
                    if total_views > 1:
                        view_index = 1
                        while view_index < total_views:
                            formatted_item, _ = format_dataset_item(resource, package_id, notes, org_info, view_index)
                            datasets_by_tag[tag_name][dataset_title].append(formatted_item)
                            view_index += 1

    _finish_read_phase()

    # Create the final catalog structure
    catalog = {
        "catalog": []
    }

    # Build the hierarchy and create individual tag files
    for tag_name, datasets in datasets_by_tag.items():
        # Create structure for the individual tag catalog
        tag_catalog = {
            "catalog": [{
                "name": tag_name,
                "type": "group",
                "members": []
            }]
        }

        # Create structure for the main catalog
        tag_group = {
            "name": tag_name,
            "type": "group",
            "members": []
        }

        for dataset_title, items in datasets.items():
            dataset_group = {
                "name": dataset_title,
                "type": "group",
                "members": items
            }
            tag_group["members"].append(dataset_group)
            tag_catalog["catalog"][0]["members"].append(dataset_group)

        # Add to the main catalog
        catalog["catalog"].append(tag_group)

        # Save and stage individual tag catalog
        tag_filename = f"tag_{tag_name.lower().replace(' ', '_')}.json"
        write_catalog_file(convert_sets_to_lists(tag_catalog), tag_filename)
        logger.info(f"Catalog for tag {tag_name} saved to: {tag_filename}")
        stage_catalog_file(tag_filename, entity_name=tag_name, entity_type='tag')

    logger.info(f"Catalog by tags complete: {len(datasets_by_tag)} tags processed")
    publish_staged_catalogs()

# ------------------------------
# Airflow DAG Configuration
# ------------------------------

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 10, 29),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=90),  # Add timeout to each task (soft upload deadline: 75 min)
}

# max_active_runs, max_active_tasks and dagrun_timeout are DAG arguments:
# Airflow ignores them inside default_args.
dag = DAG(
    'update_catalog_grouped_json',
    default_args=default_args,
    description='Generate and upload IHP-WINS.json, organization and tag catalog files every 6 hours',
    schedule_interval='0 */6 * * *',  # every 6 hours at minute 0
    catchup=False,
    max_active_runs=1,  # Allow only 1 active run at a time
    max_active_tasks=1,  # Maximum number of task instances to run concurrently
    dagrun_timeout=timedelta(hours=5),  # Add timeout to the entire DAG
)

generate_and_upload_catalog_task = PythonOperator(
    task_id='generate_and_upload_catalog',
    python_callable=generate_and_upload_catalog,
    dag=dag,
)

generate_and_upload_catalog_by_tag_task = PythonOperator(
    task_id='generate_and_upload_catalog_by_tag',
    python_callable=generate_and_upload_catalog_by_tag,
    dag=dag,
)

generate_and_upload_catalog_task >> generate_and_upload_catalog_by_tag_task
