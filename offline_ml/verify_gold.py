"""Check the Gold reader against two real Delta versions in the B3 training schema."""
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
from deltalake import write_deltalake

from .data import load,predictors


def verify():
    with TemporaryDirectory() as tmp:
        root=Path(tmp)
        data=pd.DataFrame({"event_id":["a","b","c"],"account_id":["x"]*3,
            "occurred_at":pd.date_range("2025-01-01",periods=3,freq="h",tz="UTC"),
            "amount_minor":[100,200,300],"prior_count":[0,1,2],"prior_amount_minor":[0,100,300],
            "action":["allow"]*3,"rule_version":["usd-amount-v1"]*3,
            "available_at":pd.to_datetime(["2025-01-03","2025-01-03",None],utc=True),
            "fraud":pd.array([True,False,None],dtype="boolean")})
        table=str(root/"training")
        write_deltalake(table,data)
        old,manifest=load("gold",root,table,0)
        data.loc[2,"fraud"]=True
        data.loc[2,"available_at"]=pd.Timestamp("2025-01-04",tz="UTC")
        write_deltalake(table,data,mode="overwrite")
        new,_=load("gold",root,table,1)
        again,same=load("gold",root,table,0)
        assert again.equals(old) and same["sha256"]==manifest["sha256"]
        assert old.y.isna().sum()==1 and new.y.isna().sum()==0
        assert predictors(old).equals(predictors(new))
        assert old.prior_sum.tolist()==[0,1,3]
        print("ML_GOLD_VERIFIED pinned Delta version, nullable outcome, feature stability after delayed confirmation")


if __name__=="__main__":
    verify()
