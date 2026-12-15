import os
import sys
import functools
import requests
import tempfile
import xarray as xr
import numpy as np
import json
import shutil
import pyarrow.parquet as pq
from urllib.parse import urlparse
from openeo.udf import inspect
from openeo.metadata import CubeMetadata
from ast import literal_eval
from typing import Dict, List, Tuple, Union

sys.path.append("onnx_deps")
import onnxruntime as ort

def apply_metadata(metadata: CubeMetadata, context: dict) -> CubeMetadata:
    """Rename the bands by using apply metadata
    :param metadata: Metadata of the input data
    :param context: Context of the UDF
    :return: Renamed labels
    """
    # Get the model metadata
    model_id = context.get("model_id")
    if model_id.startswith('http'):
        _ , output_band_names = get_model_metadata_artifact(model_id)
    else:
        _ , output_band_names = get_model_metadata(model_id)
    # rename band labels
    return metadata.rename_labels(dimension="bands", target=output_band_names)

@functools.lru_cache(maxsize=1)
def get_model_metadata(modelID) -> Tuple[List[str], List[str]]:
    """
    Fetches metadata for a given model ID from the WEED STAC API. The metadata includes
    the list of model URLs and the model's output band names. The search is crafted to
    ensure that only one model with the specified model ID is retrieved, as model IDs
    must be unique according to system rules. Raises an error in case of network issues,
    timeout, or if results are not unique.

    :param modelID: The unique identifier of the model for which metadata is being
        requested.
    :return: A tuple containing a list of URLs for the model (`model_urls`) and a
        list of the model's output band names (`output_band_names`).

    :raises RuntimeError: If a timeout occurs during communication with the API, if
        other network or request-related errors occur, or if the model ID is either
        not unique or not found in the system.
    """
    # search endpoint of the WEED STAC API
    search_endpoint = "https://catalogue.weed.apex.esa.int/search"
    # create the search string
    search_payload = {
        "limit": 20,
        "collections": ["model-STAC"],
        "filter": {"op": "=", "args": [{"property": "properties.modelID"}, modelID]},
        "filter-lang": "cql2-json",
    }
    # execute the search
    try:
        r = requests.post(search_endpoint, json=search_payload, timeout=(3, 5))
    except requests.exceptions.Timeout:
        raise RuntimeError("Timeout while searching for model metadata.")
    except requests.exceptions.RequestException as e:
        raise RuntimeError(f"Error while searching for model metadata: {e}")

    # handle response - here we have the rule that modelIDs have to be UNIQUE
    if r.status_code == 200:
        search_results = r.json()
        if len(search_results["features"]) > 1:
            raise RuntimeError(f"Multiple models with modelID {modelID} found.")
        elif len(search_results["features"]) == 0:
            raise RuntimeError(f"No model with modelID {modelID} found.")

        # extract needed metadata and check
        model_urls = search_results.get("features", [])[0]["properties"]["model_urls"]
        output_band_names = search_results.get("features", [])[0]["properties"]["output_band_names"]
        assert type(model_urls) is list, "model_urls is not a list"
        assert type(output_band_names) is list, "output_band_names is not a list"
        inspect(message=f"Needed metadata for model {modelID} extracted.")
    elif r.status_code == 400:
        inspect(message="Bad Request – validation errors:")
        raise RuntimeError(json.dumps(r.json(), indent=2))
    else:
        inspect(message=f"Unexpected status {r.status_code}:")
        raise RuntimeError(r.text)
    return model_urls, output_band_names

@functools.lru_cache(maxsize=1)
def get_model_metadata_artifact(modelID: str) -> Tuple[List[str], List[str]]:
    """
    Retrieves and parses metadata for a given model from its associated parquet artifact.  
    The metadata contains the list of model URLs and the model's output band names.  

    The function ensures that both `model_urls` and `output_band_names` exist in the
    metadata. If the metadata is missing, invalid, or cannot be read, an error is raised.

    :param modelID: The unique identifier of the model whose metadata should be retrieved.
    :return: A tuple containing:
        - model_urls (List[str]): A list of URLs associated with the model.
        - output_band_names (List[str]): A list of the model's output band names.

    :raises RuntimeError: If the parquet metadata cannot be read or is missing.  
    :raises ValueError: If either `model_urls` or `output_band_names` is missing from
        the metadata.
    """
    # Download model ensemble_artifact
    inspect(message=f"Downloading model file for {modelID}...")
    model_path = download_file(modelID)

    # Read metadata
    try:
        metadata = read_parquet_metadata(model_path)
    except Exception as e:
        raise RuntimeError(f"Failed to read parquet metadata for {modelID}: {e}")

    if not metadata:
        raise RuntimeError(f"No metadata found for model {modelID}")

    # Extract model URLs and band names
    if "model_urls" not in metadata or "output_band_names" not in metadata:
        raise ValueError(f"Metadata for model {modelID} is missing required fields.")

    model_urls = convert_to_list(metadata.get("model_urls", None))
    output_band_names = convert_to_list(metadata.get("output_band_names", None))
    if not output_band_names:
      raise ValueError(f"output_band_names does not exist")
    if not model_urls:
      raise ValueError(f"model_urls does not exist")

    inspect(message=f"Metadata for model {modelID} successfully extracted.")

    return model_urls, output_band_names

def read_parquet_metadata(path_parquet: str) -> dict:
    """
    Reads the key-value metadata from a Parquet file using pyarrow.

    :param path_parquet: Path to the Parquet file.
    :return: A dictionary containing metadata key-value pairs. 
        Values that are JSON strings will be converted to dicts or lists.
        Returns an empty dict if no metadata is found.
    """
    inspect(f"Reading metadata of {path_parquet} ...")
    parquet_file = pq.ParquetFile(path_parquet)
    metadata = parquet_file.metadata

    dict_metadata = {}

    if metadata is not None and metadata.metadata is not None:
        for key, value in metadata.metadata.items():
            try:
                key_object = decode_object(key)
                value_object = decode_object(value)
                dict_metadata[key_object] = value_object
            except Exception as e:
                raise RuntimeError(
                    f"Failed to decode parquet metadata key/value ({key}, {value}): {e}"
                )

    return dict_metadata

def decode_object(obj: bytes, encoding: str = "utf-8") -> object:
    """
    Decode a bytes object back into Python object.

    - First decode from bytes to string
    - Then attempt JSON parsing (for dicts/lists/numbers/bools/null)
    - If JSON parsing fails, return as plain string
    """
    if not isinstance(obj, (bytes, bytearray)):
        raise TypeError(f"decode_object expected bytes, got {type(obj)}")

    text = obj.decode(encoding)

    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text
    
def string_to_dict(string: str) -> Union[Dict, List]:
    """
    Converts a string representation of a dictionary back into a dictionary.

    :param string: The string to convert.
    :return: A dictionary object.
    """
    try:
        # Attempt to load as JSON
        return json.loads(string)
    except json.JSONDecodeError:
        # Fallback to evaluating as a Python literal
        return literal_eval(string)

def convert_to_list(input_value: Union[str, List[str]]) -> List[str]:
    """
    Parse a string representation of a list or a list object into a Python list object.

    This function takes an input that can either be a string representing a list
    or an already existing list object. If the input is a string, it utilizes
    `string_to_dict` function to convert it into a Python list. If the input is already
    a list, it simply returns the input without any modifications.

    :param input_value: The input value to parse. It can be a string that represents
        a list or a list object.
    :return: A Python list object resulting from parsing the string or directly returning
        the input list if the input is already of list type.
    """
    if not isinstance(input_value, list):
        return string_to_dict(input_value)
    else:
        return input_value

def download_file(url: str, max_file_size_mb: int = 250, cache_dir: str = "/tmp/cache",
                  timeout: Tuple[int, int] = (10, 60)) -> str:
    """
    Downloads a file from a given URL to a local cache directory, ensuring file size constraints and
    atomic operations during the download process.

    :param url: The URL of the file to download.
    :param max_file_size_mb: Maximum allowed file size in megabytes. Defaults to 250.
    :param cache_dir: Directory path to store the downloaded file. Defaults to '/tmp/cache'.
    :param timeout: A tuple representing connection and read timeout durations in seconds. Defaults to (10, 60).
    :return: The path to the downloaded file.
    """
    os.makedirs(cache_dir, exist_ok=True)

    file_name = os.path.basename(urlparse(url).path)
    file_path = os.path.join(cache_dir, file_name)

    if os.path.exists(file_path):
        inspect(message=f"File {file_path} already exists in cache.")
        return file_path

    temp_file_path = None
    try:
        with requests.get(url, stream=True, timeout=timeout) as response:
            response.raise_for_status()

            # temp file lives in cache_dir (same filesystem) so os.replace is atomic;
            # the ".part" suffix keeps it from ever being mistaken for a finished file
            with tempfile.NamedTemporaryFile(delete=False, dir=cache_dir,
                                             prefix=f"{file_name}.", suffix=".part") as temp_file:
                temp_file_path = temp_file.name
                file_size = 0
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    temp_file.write(chunk)
                    file_size += len(chunk)
                    if file_size > max_file_size_mb * 1024 * 1024:
                        raise ValueError(f"Downloaded file exceeds the size limit of {max_file_size_mb} MB")

        # atomic: concurrent workers either see no file or a complete one
        os.replace(temp_file_path, file_path)
        return file_path

    except Exception as e:
        if temp_file_path and os.path.exists(temp_file_path):
            os.remove(temp_file_path)
        raise ValueError(f"Error downloading file: {e}")

@functools.lru_cache(maxsize=38)
def load_onnx_model(model_url: str, cache_dir: str = "/tmp/cache") -> Tuple[ort.InferenceSession, Dict[str, List[str]]]:
    """
    Loads an ONNX model from a given URL, caches the model locally, and initializes an ONNX Runtime
    inference session. Additionally, extracts the input features from the model metadata.

    The function ensures the ONNX model is downloaded and locally stored in the specified cache directory
    to optimize repeated access. It also validates the model file and establishes an inference session with
    the CPU Execution Provider before safely extracting relevant metadata.

    :param model_url: The URL pointing to the ONNX model to be downloaded and loaded. The URL must provide
                      a valid ONNX model file.
    :param cache_dir: An optional directory path to store the cached ONNX model. Defaults to '/tmp/cache',
                      ensuring local caching for repeated access.
    :return: A tuple where the first element is an initialized ONNX Runtime inference session, and the second
             element is a dictionary containing the model's input features.
    :raises ValueError: If the ONNX model fails to load, initialize, or metadata extraction fails within the
                        processing steps.
    """
    try:
        # Process the model file to ensure it's a valid ONNX model
        inspect(message=f"downloading model file from {model_url}...")
        model_path = download_file(model_url, cache_dir=cache_dir)

        # Initialize the ONNX Runtime session
        inspect(message=f"Initializing ONNX Runtime session for model at {model_path}...")
        so = ort.SessionOptions()
        so.inter_op_num_threads = 1
        so.intra_op_num_threads = 1
        so.graph_optimization_level = ort.GraphOptimizationLevel.ORT_DISABLE_ALL
        ort_session = ort.InferenceSession(model_path, sess_options=so, providers=["CPUExecutionProvider"])

        # Extract metadata
        model_meta = ort_session.get_modelmeta()

        input_features = model_meta.custom_metadata_map.get("input_features", "")
        if input_features:
            if input_features.startswith('"') and input_features.endswith('"'):
                input_features = input_features[1:-1]
        input_features = [band.strip() for band in input_features.split(",")]

        metadata = {
            "input_features": input_features,
        }

        inspect(message=f"Successfully extracted metadata from model at {model_path}...")
        return ort_session, metadata

    except Exception as e:
        raise ValueError(f"Failed to load ONNX model from {model_url}: {e}")

def preprocess_input(input_xr: xr.DataArray,
                     ort_session: ort.InferenceSession) -> Tuple[np.ndarray, Tuple[int, int, int]]:
    """
    Preprocesses input data for model inference using an ONNX runtime session. This
    function takes an xarray DataArray, rearranges its dimensions, and reshapes its
    values to match the input requirements of the ONNX model specified by the given
    ONNX InferenceSession.

    :param input_xr: Input data in the format of an xarray DataArray. The expected
        dimensions are "y", "x", and "bands", and the order of the dimensions will
        be transposed to match this requirement.
    :param ort_session: ONNX runtime inference session that specifies the model for
        inference. Used to determine the required input shape of the model.
    :return: A tuple containing:
        - A numpy array formatted to fit the input shape of the ONNX model.
        - The original shape of the input data as a tuple with the transposed "y",
          "x", and "bands" dimensions.
    """
    input_xr = input_xr.transpose("y", "x", "bands")
    input_shape = input_xr.shape
    input_np = input_xr.values.reshape(-1, ort_session.get_inputs()[0].shape[1])
    return input_np, input_shape

def run_inference(input_np: np.ndarray, ort_session: ort.InferenceSession) -> List[Dict[Union[str, int], float]]:
    """
    Executes inference using an ONNX Runtime session and input numpy array. This function
    constructs the input data for the ONNX runtime, runs the session, and extracts the
    output probabilities as list of dictionaries.

    :param input_np: Numpy array containing the input tensor data for the inference.
    :param ort_session: ONNX Runtime inference session object used to execute the model.
    :return: A list of dictionaries where each dictionary maps string labels to their
        corresponding probability values for each sample, as obtained from the model's output.
    """
    ort_inputs = {ort_session.get_inputs()[0].name: input_np}
    ort_outputs = ort_session.run(None, ort_inputs)
    probabilities_dicts = ort_outputs[1]  # just take probability results
    return probabilities_dicts

def to_byte_percentages(prob: np.ndarray) -> np.ndarray:
    """
    Converts probabilities into byte percentages for use in image processing or
    similar applications. The function ensures that values are rounded and
    adjusted to ensure the total does not exceed 100 per-pixel while preserving
    the distribution as closely as possible.

    The function clips the input probabilities to stay within the range [0, 100],
    then floors the values. It calculates the difference between the floored values
    and the targeted rounded total, determining how the remaining fractional
    portion should be redistributed. This ensures precise and balanced byte
    percentage scaling.

    :param prob: A numpy ndarray representing probabilities. Values should
        be non-negative and are clipped to stay in the range [0, 100].

    :return: A numpy ndarray where each value is an integer in the range [0, 100],
        representing byte-scaled percentages. The sum of values for each pixel
        across all bands does not exceed 100.
    """
    prob = np.clip(prob, 0, 100)
    floored = np.floor(prob)
    # target per-pixel total, never above 100
    target = np.minimum(np.rint(prob.sum(axis=0)), 100)
    n_extra = (target - floored.sum(axis=0)).astype(int)          # (y, x), >= 0
    # rank bands per pixel by fractional part (largest first)
    rank = np.argsort(np.argsort(-(prob - floored), axis=0), axis=0)
    floored += rank < n_extra
    return floored.astype("uint8")

def postprocess_output(probabilities_dicts: List[Dict[Union[str, int], float]],
                       input_shape: Tuple[int, int, int]) -> np.ndarray:
    """
    Processes the output probabilities of a model into a reshaped and scaled NumPy array.

    This function takes a list of dictionaries representing the probabilities for each
    class per sample, along with the input shape of the data. It then processes the
    probabilities into a 3D array where each band represents the scaled class probabilities,
    reshaped based on the given input shape. The resulting array is scaled to percentages
    (0-100) and converted to byte format.

    :param probabilities_dicts: A list where each dictionary contains probabilities
        for each class, with class labels as keys and their corresponding probabilities as values.
    :param input_shape: A tuple representing the input shape in the form (height, width, bands).
    :return: A 3D NumPy array of shape (bands, height, width) containing scaled
        probabilities for each class in byte format.
    """

    # get the class labels assuming they are the same across all dictionaries (probabilities)
    class_labels = list(probabilities_dicts[0].keys())

    if (0 in class_labels) or ('0' in class_labels):
        inspect(message=f"* detected FAKE label from single-class-model. Fake result removed.")
    # remove fake labels from single-class-models
    class_labels = [l for l in class_labels if l not in [0, '0']]

    # Convert probabilities from dicts for each sample into a 2D array with shape (n_samples, n_classes)
    probabilities = np.array([[prob[class_id] for class_id in class_labels] for prob in probabilities_dicts])

    # Reshape probabilities into (bands, y, x), scale and convert to Byte
    probabilities = probabilities.T.reshape(len(class_labels), input_shape[0], input_shape[1]) * 100  # Scale by 100
    probabilities = to_byte_percentages(probabilities)  # Convert to byte percentages

    return probabilities

def create_output_xarray(probabilities: np.ndarray, input_xr: xr.DataArray) -> xr.DataArray:
    """
    Generate an xarray.DataArray output based on the input probabilistic numpy array and the
    coordinate information from the input xarray.DataArray. This function takes the probability
    data and organizes it into a structured DataArray format with dimensions and corresponding
    coordinates inherited from the reference input.

    :param probabilities: A 3D numpy array containing probability values structured in
        [bands, y, x] format. Represents the generated probabilities for input data.
    :param input_xr: The input reference xarray.DataArray. Used to inherit x and y coordinate
        information and ensure the output DataArray retains the input spatial alignment.
    :return: A 3D xarray.DataArray, structured with the given probabilities, and
        dimensions [bands, y, x]. Its coordinates for y and x are derived from the input_xr.
    """
    return xr.DataArray(
        probabilities,
        dims=["bands", "y", "x"],
        coords={"y": input_xr.coords["y"], "x": input_xr.coords["x"]},
    )

def ensure_no_missing_bands(cube: xr.DataArray, required_bands: List[str]) -> xr.DataArray:
    """
    Ensure `cube` contains all `required_bands` along the 'bands' dimension.
    Raises an error if any bands are missing.

    :param cube: Input xarray DataArray with a 'bands' dimension (plus spatial/time dims).
    :param required_bands: The list of band names needed.
    :return: The original DataArray if no bands are missing.
    """
    existing = set(cube.coords["bands"].values)
    missing = [b for b in required_bands if b not in existing]
    if missing:
        raise ValueError(f"Missing bands: {missing}. Execution halted.")
    
    return cube

def apply_datacube(cube: xr.DataArray, context: Dict) -> xr.DataArray:
    """
    Applies multiple ONNX models on a given data cube for inference. The function ensures that the input
    cube is processed to fill any missing values and is in the correct data type to be compatible with the
    models. Models are loaded from the specified context, and their corresponding metadata is utilized to
    select appropriate sub-bands from the cube. Each model is applied sequentially, and the results are
    assembled into an output cube with all processed band outputs.

    Note: The function name and arguments are defined by the UDF API.
    More information can be found here:
    https://open-eo.github.io/openeo-python-client/udf.html#udf-function-names-and-signatures

    :param cube: The data cube on which the models will be applied. It must be an `xr.DataArray`.
    :param context: A dictionary that includes inference configuration, notably the list of models under
        "model_list" key.
    :return: An `xr.DataArray` representing the processed output cube after successfully applying all models.
    """
    # Make sure the cube is in the right dtype for inference
    # NaN values are defined by open EO as np.nan and will be ignored 
    cube = cube.astype("float32")

    # get the list of models to apply on the cube from context
    model_id = context.get("model_id")
    if model_id.startswith('http'):
        model_urls, output_band_names = get_model_metadata_artifact(model_id)
    else:
        model_urls, output_band_names = get_model_metadata(model_id)
    expected_band_len = len(output_band_names)

    # loop over the models and apply on input array
    output_cube_initialized = False
    for i, url in enumerate(model_urls):
        inspect(message=f"running inference for: {url}")

        # load the ONNX model and extract metadata
        ort_session, metadata = load_onnx_model(url, cache_dir="/tmp/cache")
        input_bands = metadata["input_features"]

        # Ensure they are no missing bands for executing inference
        cube = ensure_no_missing_bands(cube, required_bands=input_bands)

        # Subset the data array using the selected indices
        inspect(message=f"Subsetting the feature datacube by needed input features.")
        subsampled_data_array = cube.sel(bands=input_bands)

        # preprocess input array to numpy array in correct shape
        input_np, input_shape = preprocess_input(subsampled_data_array, ort_session)
        # run inference
        inspect(message=f"Running inference ...")
        probabilities_dicts = run_inference(input_np, ort_session)
        # post-process probabilities to correct shape and Byte dtype
        inspect(message=f"Post-processing probabilities and converting to xarray DataArray...")
        probabilities = postprocess_output(probabilities_dicts, input_shape)
        # convert back to Xarray DataArray
        model_output_cube = create_output_xarray(probabilities, subsampled_data_array)

        # merge the model results into one super-cube
        inspect(message=f"add model output to overall output cube")
        if not output_cube_initialized:
            # Initialize the output_cube only on the first iteration
            output_cube = model_output_cube
            output_cube_initialized = True
        else:
            # Append to output_cube starting from the second iteration
            output_cube = xr.concat([output_cube, model_output_cube], dim="bands")
            
    # make sure output Xarray has the correct dtype
    output_cube = output_cube.astype("uint8")

    # final check
    if output_cube.sizes["bands"] != expected_band_len:
        raise ValueError(f"Expected {expected_band_len} bands in output, got {output_cube.sizes['bands']}")
    else:
        inspect(message=f"Successfully applied all models on the input datacube. {output_cube.sizes['bands']} of "
                        f"{expected_band_len} expected habitat proba bands generated.")

    return output_cube
