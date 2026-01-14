from minio import Minio
from utils.settings import settings

def get_minio_client() -> Minio:
    """
    Initializes and returns a MinIO client.
    """
    return Minio(
        settings.MINIO_ENDPOINT,
        access_key=settings.ACCESS_KEY,
        secret_key=settings.SECRET_KEY,
        secure=False
    )

def create_minio_bucket(bucket_name: str):
    """
    Creates the specified bucket in MinIO if it does not already exist.
    """
    client = get_minio_client()
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
        print(f"Created MinIO bucket: {bucket_name}")
    else:
        print(f"MinIO bucket already exists: {bucket_name}")


def delete_minio_bucket(bucket_name: str):
    """
    Deletes the specified bucket in MinIO along with all its objects.
    """
    client = get_minio_client()
    if client.bucket_exists(bucket_name):
        objects = client.list_objects(bucket_name, recursive=True)
        for obj in objects:
            client.remove_object(bucket_name, obj.object_name)
        client.remove_bucket(bucket_name)
        print(f"Deleted MinIO bucket and all its contents: {bucket_name}")
    else:
        print(f"MinIO bucket does not exist: {bucket_name}")
