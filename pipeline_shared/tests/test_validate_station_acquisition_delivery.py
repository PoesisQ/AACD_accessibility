from pipeline_shared.validate_station_acquisition_delivery import CONTROL_FILES


def test_delivery_control_files_are_explicit() -> None:
    assert CONTROL_FILES == {
        "DeliveryInventory/delivery_manifest.csv",
        "DeliveryInventory/delivery_qa.json",
    }
