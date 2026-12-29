/*
**
** Vector test database t_mgvector. A MongoDB vector is a BinData subtype 9 value of float32, int8 or packed bit elements.
**
** The values avoid -0 and NaN: JSON cannot hold them, so they do not survive a copy through a JSON file or another database.
**
*/

db = db.getSiblingDB('t_mgvector')
db.dropDatabase()

// A linear congruential generator, so that every load creates the same values.

let seed = 20261209
function random() {
  seed = (seed * 1103515245 + 12345) % 2147483648
  return seed / 2147483648
}

// Edge cases: values that need all 9 digits of a float32, the largest and smallest normal and subnormal float32 values, int8 limits,
// and packed bit vectors whose number of bits is not a multiple of 8, so that the last byte is padded.

db.vector_types.insertMany([{
  _id        : 1
, float_col  : Binary.fromFloat32Array(new Float32Array([0.1, 0.2, 0.3]))
, int8_col   : Binary.fromInt8Array(new Int8Array([-128, -1, 0, 1, 127]))
, bit_col    : Binary.fromBits([1, 0, 1, 1, 0, 0, 0, 1, 1, 1])
, label      : 'small'
},{
  _id        : 2
, float_col  : Binary.fromFloat32Array(new Float32Array([3.4028234663852886e38, -3.4028234663852886e38, 1.1754943508222875e-38, -1.1754943508222875e-38, 1.1754942106924411e-38, 1.401298464324817e-45, -1.401298464324817e-45, 16777217]))
, int8_col   : Binary.fromInt8Array(new Int8Array([127, 126, -127, -128]))
, bit_col    : Binary.fromBits([1, 1, 1, 1, 1, 1, 1, 1])
, label      : 'extremes'
},{
  _id        : 3
, float_col  : null
, int8_col   : null
, bit_col    : null
, label      : 'nulls'
},{
  _id        : 4
, float_col  : Binary.fromFloat32Array(new Float32Array([1/3, 2/3]))
, int8_col   : Binary.fromInt8Array(new Int8Array([42]))
, bit_col    : Binary.fromBits([0])
, label      : 'short'
}])

// Float32 embeddings of 1536 elements, int8 vectors of 256 elements and packed bit vectors of 1021 bits.

const embeddings = []
const int8_vectors = []
const bit_vectors = []
for (let i = 1; i <= 100; i++) {
  embeddings.push({_id: i, label: `embedding ${i}`, embedding: Binary.fromFloat32Array(Float32Array.from({length: 1536}, () => (random() * 2) - 1))})
}
for (let i = 1; i <= 50; i++) {
  int8_vectors.push({_id: i, quantized: Binary.fromInt8Array(Int8Array.from({length: 256}, () => Math.floor(random() * 256) - 128))})
  bit_vectors.push({_id: i, bits: Binary.fromBits(Array.from({length: 1021}, () => (random() < 0.5) ? 0 : 1))})
}
db.embeddings.insertMany(embeddings)
db.int8_vectors.insertMany(int8_vectors)
db.bit_vectors.insertMany(bit_vectors)

printjson({
  vector_types : db.vector_types.countDocuments()
, embeddings   : db.embeddings.countDocuments()
, int8_vectors : db.int8_vectors.countDocuments()
, bit_vectors  : db.bit_vectors.countDocuments()
})
