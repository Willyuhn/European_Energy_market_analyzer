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
        with self.assertRaises(ValueError):
            capacity(xml,2026)
