import unittest
from residual import bounds, parse, ZONE, combine

class Pilot(unittest.TestCase):
    def test_calendar(self):
        for day,hours in [('2025-03-24',167),('2025-10-20',169),('2025-01-13',168)]:
            a,b=bounds(day)
            self.assertEqual((b-a)/3600,hours)

    def test_curves(self):
        a,b=bounds('2025-01-13')
        xml=f"""<Document xmlns="urn:test"><TimeSeries><inBiddingZone_Domain.mRID>{ZONE}</inBiddingZone_Domain.mRID>
        <quantity_Measure_Unit.name>MAW</quantity_Measure_Unit.name><curveType>A03</curveType>
        <MktPSRType><psrType>B16</psrType></MktPSRType><Period><timeInterval>
        <start>2025-01-12T23:00Z</start><end>2025-01-13T00:00Z</end></timeInterval>
        <resolution>PT15M</resolution><Point><position>1</position><quantity>20</quantity></Point>
        <Point><position>3</position><quantity>5</quantity></Point></Period></TimeSeries></Document>"""
        self.assertEqual(list(parse(xml,'A75',a,b)['B16'].values()),[20,20,5,5])
        self.assertNotIn(a+900,parse(xml.replace('A03','A01'),'A75',a,b)['B16'])
        out=xml.replace('inBidding','outBidding')
        self.assertFalse(parse(out,'A75',a,b))
        self.assertEqual(parse(out,'A65',a,b)['load'][a],20)
        with self.assertRaises(ValueError):
            combine({}, {}, a,b)

class Capacity(unittest.TestCase):
    def test_capacity(self):
        from residual import capacity
        xml=f"""<Document xmlns="urn:test"><TimeSeries><inBiddingZone_Domain.mRID>{ZONE}</inBiddingZone_Domain.mRID>
        <quantity_Measure_Unit.name>MAW</quantity_Measure_Unit.name>
        <MktPSRType><psrType>B16</psrType></MktPSRType><Period><timeInterval>
        <start>2024-12-31T23:00Z</start><end>2025-12-31T23:00Z</end></timeInterval>
        <resolution>P1Y</resolution><Point><position>1</position><quantity>86951.58</quantity></Point>
        </Period></TimeSeries></Document>"""
        self.assertEqual(capacity(xml,2025),{'B16':86951.58})
        for code in ('B02','B03','B04','B05','B06','B07','B08'):
            self.assertEqual(capacity(xml.replace('B16',code),2025),{code:86951.58})
        with self.assertRaises(ValueError):
            capacity(xml,2026)

class YearHours(unittest.TestCase):
    def test_calendar_and_totals(self):
        from operating_year import edge, aggregate
        self.assertEqual((edge(13)-edge(1))//900,35040)
        self.assertEqual((edge(4)-edge(3))//3600,743)
        self.assertEqual((edge(11)-edge(10))//3600,745)
        s=dict(load=[100],B16=[10],B18=[4],B19=[8],B04=[5],B02=[22],B10=[10],B11=[3])
        self.assertEqual(aggregate(s),[[100,10,12,3,27]])
        s['B04']=[None]
        self.assertIsNone(aggregate(s)[0][-1])

    def test_demonstrated_by_fuel(self):
        from operating_year import demonstrated
        self.assertEqual(demonstrated({'B02':[0,2,None],'B04':[None,8,7],'B05':[None],'B16':[20]}),
                         {'B02':2,'B04':8,'B05':None})
