"""Code nhóm viết (không thuộc thuml).

Danh sách kênh của tập Việt Nam, tách khỏi `bdwf.spark.features` để code không cần pyspark (streaming producer,
test chạy trên host) vẫn dùng được. `bdwf.spark.features` import lại tên này nên import cũ vẫn chạy.
"""

CHANNELS = ["temperature", "dew_point_temperature", "relative_humidity", "pressure",
            "wind_speed", "wind_dir_sin", "wind_dir_cos", "visibility"]
