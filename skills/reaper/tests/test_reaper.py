"""Independent controls frozen before the Reaper implementation."""
import unittest
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from reaper import diagnose, compare

def row(p,c,state,**extra):
    return dict(producer=p,consumer=c,state=state,observed=state in ("qualified","failed"),qualified=state=="qualified",**extra)
class ReaperTests(unittest.TestCase):
    def test_failure_vs_blocked_and_transport(self):
        cut={"a":{"state":"qualified"},"b":{"state":"failed"},"c":{"state":"blocked"},"d":{"state":"qualified"},"e":{"state":"unknown"}}
        edges=[row("a","b","failed"),row("b","c","blocked"),row("a","d","qualified"),row("a","e","unknown",transport_only=True)]
        r=diagnose(edges,cut,dependencies={"a":[],"b":["a"],"c":["b"],"d":["a"],"e":["a"]})
        self.assertEqual(r["coverage"]["nodes"]["failed"],1)
        self.assertEqual(r["coverage"]["nodes"]["blocked"],1)
        self.assertEqual(r["coverage"]["nodes"]["unknown"],1)
        self.assertEqual(r["findings"][0]["failed"],"b")
        self.assertEqual(r["findings"][0]["earliest_supported"],"b")
        self.assertIn("d",r["findings"][0]["contrary_successes"])
        self.assertEqual(r["repairs"],[])
    def test_missing_duty_omission_detected(self):
        r=diagnose([],{"a":{"state":"qualified"}},dependencies={"a":[],"b":["a"]})
        self.assertEqual(r["coverage"]["nodes"]["unobserved"],1)
        self.assertEqual(r["coverage"]["edges"]["missing"],1)
        self.assertFalse(r["scope_complete"])
    def test_upstream_failure_is_not_two_independent_causes(self):
        r=diagnose([row("a","b","failed")],{"a":{"state":"failed"},"b":{"state":"failed"}},dependencies={"a":[],"b":["a"]})
        self.assertEqual(next(x for x in r["findings"] if x["failed"]=="b")["earliest_supported"],"a")
        self.assertEqual(next(x for x in r["findings"] if x["failed"]=="b")["localization"],"upstream-supported")
    def test_hypothesis_not_causal_verdict(self):
        cut={"a":{"state":"qualified","factors":["shared"]},"b":{"state":"failed","factors":["shared","changed"]},"c":{"state":"qualified","factors":["shared"]}}
        r=diagnose([],cut,dependencies={name:[] for name in cut})
        shared=next(x for x in r["hypotheses"] if x["factor"]=="shared")
        self.assertEqual(shared["contrary_successes"],["a","c"])
        self.assertFalse(shared["causally_qualified"])
        self.assertEqual(r["repairs"],[])
        self.assertIsNotNone(r["discriminator"])
    def test_canary_occurrence_denominator_is_not_placement_count(self):
        edge=dict(producer="a",consumer="b",placement_key="canary:123",state="failed",
                  disposition="failed",expected_count=3,actual_count=2,matched_count=2,
                  qualified_count=1,missing_count=1,extra_count=0,invalid_count=0,failed_count=1)
        r=diagnose([edge],{"a":{"state":"qualified"},"b":{"state":"failed"}},
                   dependencies={"a":[],"b":["a"]})
        self.assertEqual(r["coverage"]["matrix_rows"],1)
        self.assertEqual(r["coverage"]["occurrences"]["expected_count"],3)
        self.assertEqual(r["coverage"]["occurrences"]["actual_count"],2)
        self.assertEqual(r["coverage"]["occurrences"]["failed_count"],1)
    def test_compare_keeps_denominators_and_changed_states(self):
        a={"a":{"state":"failed"},"b":{"state":"qualified"},"c":{"state":"unknown"}}
        b={"a":{"state":"qualified"},"b":{"state":"failed"},"d":{"state":"failed"}}
        r=compare(a,b)
        self.assertEqual(r["corrected"],["a"])
        self.assertEqual(r["regressed"],["b"])
        self.assertEqual(r["removed"],["c"])
        self.assertEqual(r["newly_exposed"],["d"])
        self.assertEqual((r["before_count"],r["after_count"]),(3,3))
    def test_observer_and_repair_controls_not_fabricated(self):
        r=diagnose([],{"a":{"state":"failed"}},dependencies={"a":[]},observer_controls={"lawful":True,"faulty":False,"missing":True})
        self.assertFalse(r["observer_qualified"])
        self.assertEqual(r["repairs"],[])
    def test_joint_hypothesis_requires_all_conditions(self):
        cut={"f":{"state":"failed","factors":["x","y"]},"x":{"state":"qualified","factors":["x"]},"y":{"state":"qualified","factors":["y"]}}
        r=diagnose([],cut,dependencies={k:[] for k in cut})
        joint=next(x for x in r["hypotheses"] if x.get("members")==["x","y"])
        self.assertEqual(joint["predicted_failures"],["f"])
        self.assertEqual(joint["contrary_successes"],[])
        self.assertFalse(joint["causally_qualified"])
if __name__=="__main__": unittest.main()

