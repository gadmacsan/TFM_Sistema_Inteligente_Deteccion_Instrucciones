"""
hotpath - Biblioteca comun del Hot Path del TFM.

Reune la logica que antes solo vivia en el cuaderno del modelo, para poder probarla
con tests y reutilizarla en los scripts de evaluacion (generalizacion a 2018, comparacion
de clasificadores). El cuaderno `notebooks/01_modelo_hotpath.ipynb` sigue siendo el
procedimiento documentado de entrenamiento; este paquete aplica EXACTAMENTE la misma
logica (misma limpieza, misma particion, mismas metricas).

Modulos:
  mapping_2018 : mapeo de columnas y etiquetas de CSE-CIC-IDS2018 a schema_v1
  dataset      : carga de CSV (2017 o 2018) a un DataFrame con los campos de schema_v1, y limpieza
  split        : particion cronologica por clase con embargo
  metrics      : metricas multiclase y de la vista binaria (ataque frente a benigno)
  model        : pipeline de scikit-learn, exportacion a ONNX y predictor ONNX
"""
