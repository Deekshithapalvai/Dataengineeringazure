
from transformations.dim_artist import transform_artist
from transformations.dim_date import transform_date
from transformations.dim_track import transform_track
from transformations.dim_user import transform_user
from transformations.fact_stream import transform_fact_stream


TRANSFORMATION_REGISTRY = {
    "dim_artist": transform_artist,
    "dim_date": transform_date,
    "dim_track": transform_track,
    "dim_user": transform_user,
    "fact_stream": transform_fact_stream
}


def get_transformation(transformation_name):

    if transformation_name not in TRANSFORMATION_REGISTRY:
        raise ValueError(
            f"Transformation not found: {transformation_name}"
        )

    return TRANSFORMATION_REGISTRY[transformation_name]
