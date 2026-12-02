from ctypes import CDLL, POINTER, c_double, c_int, c_int64, c_uint8, c_void_p
from pathlib import Path
import subprocess
import numpy as np


class RollingPercentile:
    def __init__(self, directory):
        binary=directory/"percentile.so"
        source=Path(__file__).with_name("rolling.cpp")
        subprocess.run(["g++","-std=c++17","-O2","-shared","-fPIC",str(source),"-o",str(binary)],check=True)
        self.lib=CDLL(str(binary))
        self.lib.create_clock.restype=c_void_p
        self.lib.destroy_clock.argtypes=[c_void_p]
        self.lib.classify.argtypes=[c_void_p,c_int64,POINTER(c_int64),POINTER(c_double),POINTER(c_uint8)]
        self.lib.classify.restype=c_int
        self.handle=self.lib.create_clock()
        if not self.handle:raise MemoryError("rolling percentile allocation")
        self.test_boundaries()

    def test_boundaries(self):
        window=2592000000
        ts=np.array([0,0,1,1,3,7,window,window,window+1,window+8],dtype=np.int64)
        values=np.array([3,5,5,7,1,10,9,10,30,4],dtype=float)
        expected=[]
        for i,t in enumerate(ts):
            hist=values[:i][ts[:i]>=t-window]
            expected.append(bool(hist.size and values[i]>np.quantile(hist,0.99)))
        labels=self.labels(ts,values)
        if not np.array_equal(labels,np.array(expected)):raise AssertionError("independent rolling percentile boundary fixture")
        self.lib.destroy_clock(self.handle)
        self.handle=self.lib.create_clock()
        if not self.handle:raise MemoryError("rolling percentile allocation")

    def labels(self,ts,notional):
        ts=np.ascontiguousarray(ts,dtype=np.int64)
        notional=np.ascontiguousarray(notional,dtype=np.float64)
        if not np.all(np.isfinite(notional)):raise ValueError("nonfinite fill notional")
        out=np.empty(len(ts),dtype=np.uint8)
        code=self.lib.classify(self.handle,len(ts),ts.ctypes.data_as(POINTER(c_int64)),
            notional.ctypes.data_as(POINTER(c_double)),out.ctypes.data_as(POINTER(c_uint8)))
        if code:raise ValueError("rolling percentile input is inconsistent or allocation failed")
        return out

    def close(self):
        if self.handle:
            self.lib.destroy_clock(self.handle)
            self.handle=None
