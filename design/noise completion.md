5. Tick D — Remove legacy normalization
Once the extended tock passes, simplify the implementation so normalization is unconditional.

Required source files:
File	Planned change
noise_library.py	Remove optional normalization from NoiseParams; normalize unconditionally
noise_engine.py	Remove obsolete normalization handling
noise_tab.py	Remove legacy normalization handling, if present
schema.py	Remove the normalize configuration field
render.yml	Remove all six normalize: true declarations